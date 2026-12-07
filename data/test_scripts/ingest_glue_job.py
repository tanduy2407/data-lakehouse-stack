#!/usr/bin/env python3
from datetime import date, datetime
import logging
import sys
import time

from sqlalchemy.exc import (
	OperationalError,
	ProgrammingError,
	IntegrityError,
	DatabaseError,
)

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
	col,
	current_timestamp,
	dayofmonth,
	count as spark_count,
	concat_ws,
	lit,
	month,
	try_to_timestamp,
	when,
	year,
	max as spark_max,
)
from pyspark.sql.window import Window

from mssql_connector import MSSQLConnector
from schema_registry import SchemaRegistry
from store_to_s3 import S3Client


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class FailFastIngestionError(RuntimeError):
	"""Signal a non-retryable ingestion failure."""


class Ingestion:
	@staticmethod
	def read_watermark() -> str:
		"""Return the watermark for incremental loads."""
		watermark = "2026-01-01T00:00:00"
		logger.info("Loaded watermark value: %s", watermark)
		return watermark

	@staticmethod
	def calculate_new_watermark(
		dataframe: DataFrame,
		watermark_column: str,
	) -> str | None:
		"""Return the greatest watermark value as a string."""
		if not isinstance(watermark_column, str) or not watermark_column.strip():
			raise ValueError("Watermark column must be a non-empty string")
		if watermark_column not in dataframe.columns:
			raise ValueError(f"DataFrame must contain {watermark_column}")
		new_watermark = dataframe.agg(
			spark_max(col(watermark_column)).alias("new_watermark")
		).first()["new_watermark"]
		if new_watermark is None:
			logger.info("DataFrame is empty; no new watermark was generated")
			return None
		if isinstance(new_watermark, (date, datetime)):
			watermark = new_watermark.isoformat()
		else:
			watermark = str(new_watermark)
		logger.info("Next watermark should be: %s", watermark)
		return watermark

	@staticmethod
	def save_watermark(watermark: str) -> None:
		"""Persist the watermark for the next run."""
		if not isinstance(watermark, str) or not watermark.strip():
			raise ValueError("Watermark must be a non-empty string")
		# TODO: write to the real state store (DynamoDB/S3/Glue bookmark)
		logger.info("Saved watermark value: %s", watermark)

	@staticmethod
	def process_fail_fast(
		dataframe: DataFrame,
		schema_registry: SchemaRegistry,
	) -> None:
		"""Fail immediately when the source schema does not match."""
		if not schema_registry.validate_schema(dataframe):
			logger.error("Source schema does not match the configured definition")
			raise FailFastIngestionError(
				"Source schema does not match the configured definition"
			)
		logger.info("Source schema validated")

	@staticmethod
	def validate_data(
		dataframe: DataFrame,
		validation_rules: dict[str, tuple[str, ...]],
	) -> DataFrame:
		"""Return all rows with validation errors attached."""
		required_columns = validation_rules["required_columns"]
		key_columns = validation_rules["key_columns"]
		unique_columns = validation_rules["unique_columns"]
		timestamp_columns = validation_rules["timestamp_columns"]
		if "_validation_errors" in dataframe.columns:
			raise ValueError("DataFrame already contains _validation_errors")

		fields = {field.name: field for field in dataframe.schema.fields}
		configured_columns = (
			set(required_columns)
			| set(key_columns)
			| set(unique_columns)
			| set(timestamp_columns)
		)
		missing_columns = configured_columns - set(fields)
		if missing_columns:
			raise ValueError(
				"DataFrame is missing validation columns: "
				+ ", ".join(sorted(missing_columns))
			)
		for column_name in timestamp_columns:
			if fields[column_name].dataType.simpleString() not in {
				"string",
				"date",
				"timestamp",
				"timestamp_ntz",
			}:
				raise ValueError(
					f"{column_name} must be a string, date, or timestamp column"
				)

		non_null_columns = tuple(dict.fromkeys((*required_columns, *key_columns)))
		validation_errors = [
			when(col(column_name).isNull(), lit(f"{column_name} is null"))
			for column_name in non_null_columns
		]
		if key_columns:
			all_key_values_present = col(key_columns[0]).isNotNull()
			for key in key_columns[1:]:
				all_key_values_present = all_key_values_present & col(key).isNotNull()
			duplicate_keys = spark_count(lit(1)).over(
				Window.partitionBy(*[col(key) for key in key_columns])
			)
			validation_errors.append(
				when(
					all_key_values_present & (duplicate_keys > 1),
					lit("duplicate primary key"),
				)
			)
		for column_name in unique_columns:
			duplicate_values = spark_count(lit(1)).over(
				Window.partitionBy(col(column_name))
			)
			validation_errors.append(
				when(duplicate_values > 1, lit(f"duplicate {column_name}"))
			)
		for column_name in timestamp_columns:
			timestamp_column = col(column_name)
			if fields[column_name].dataType.simpleString() == "string":
				timestamp_column = try_to_timestamp(timestamp_column)
			validation_errors.append(
				when(
					col(column_name).isNotNull() & timestamp_column.isNull(),
					lit(f"{column_name} is not a valid timestamp or date"),
				)
			)

		validated = dataframe.withColumn(
			"_validation_errors", concat_ws("; ", *validation_errors)
		)
		return validated

	@staticmethod
	def filter_valid_records(dataframe: DataFrame) -> DataFrame:
		"""Return valid rows without the temporary validation column."""
		if "_validation_errors" not in dataframe.columns:
			raise ValueError("DataFrame must contain _validation_errors")
		return dataframe.filter(col("_validation_errors") == "").drop(
			"_validation_errors"
		)

	@staticmethod
	def filter_invalid_records(dataframe: DataFrame) -> DataFrame:
		"""Return rejected rows, retaining their validation reasons."""
		if "_validation_errors" not in dataframe.columns:
			raise ValueError("DataFrame must contain _validation_errors")
		return dataframe.filter(col("_validation_errors") != "")

	@staticmethod
	def write_rejected_records(
		rejected: DataFrame,
		s3_client: S3Client,
		error_s3_uri: str,
	) -> int:
		"""Append rejected rows to the error bucket and return their count."""
		if not isinstance(error_s3_uri, str) or not error_s3_uri.strip():
			raise ValueError("Error S3 URI must be a non-empty string")
		rejected_count = rejected.count()
		if rejected_count:
			s3_client.write_parquet(rejected, error_s3_uri, mode="append")
			logger.warning(
				"Wrote %d invalid rows to %s", rejected_count, error_s3_uri
			)
		return rejected_count

	@staticmethod
	def _apply_watermark_filter(
		query: str,
		watermark_value: str,
		watermark_column: str,
	) -> str:
		"""Apply the watermark filter to the query."""
		if not isinstance(query, str) or not query.strip():
			raise ValueError("Query must be a non-empty string")
		if not isinstance(watermark_value, str) or not watermark_value.strip():
			raise ValueError("Watermark value must be a non-empty string")
		if not isinstance(watermark_column, str) or not watermark_column.strip():
			raise ValueError("Watermark column must be a non-empty string")
		normalized_query = query.strip().rstrip(";").strip()
		filtered_query = f"{normalized_query} WHERE {watermark_column} > '{watermark_value}'"
		logger.info(
			"Applied watermark filter: %s > %s",
			watermark_column,
			watermark_value,
		)
		return filtered_query
	
	@staticmethod
	def count_incremental_source_rows(
		connector: MSSQLConnector,
		spark_session,
		query: str,
		watermark_value: str,
		watermark_column: str,
	) -> int:
		"""Return the number of source rows newer than the watermark."""
		filtered_query = Ingestion._apply_watermark_filter(
			query,
			watermark_value,
			watermark_column,
		)
		# Push the count down to database instead of loading rows into Spark
		count_query = (
			f"SELECT COUNT(*) AS row_count FROM ({filtered_query}) AS watermark_rows"
		)
		try:
			row_count = connector.execute_query(spark_session, count_query).first()[
				"row_count"
			]
		except Exception as error:
			raise RuntimeError(f"Failed to count SQL Server rows: {error}") from error
		logger.info(
			"Source rows after watermark %s: %d",
			watermark_value,
			row_count,
		)
		return int(row_count)

	@staticmethod
	def sum_source_row_counts(
		*row_counts: int,
	) -> int:
		"""Return the sum of one or more already-calculated source row counts."""
		if not row_counts:
			raise ValueError("At least one source row count is required")
		total_rows = sum(row_counts)
		logger.info("Total rows across %d sources: %d", len(row_counts), total_rows)
		return total_rows

	@staticmethod
	def calculate_rows_per_poll(
		pending_rows: int,
		total_pending_rows: int,
		batch_size: int,
	) -> int:
		"""Return a source's proportional share of the batch, rounded up."""
		if total_pending_rows <= 0:
			raise ValueError("total_pending_rows must be positive")
		if pending_rows < 0 or pending_rows > total_pending_rows:
			raise ValueError("pending_rows must be between zero and total_pending_rows")
		if batch_size <= 0:
			raise ValueError("batch_size must be positive")
		return (
			pending_rows * batch_size + total_pending_rows - 1
		) // total_pending_rows
	
	@staticmethod
	def _build_polling_query(
		query: str,
		watermark_value: str,
		watermark_column: str,
		rows_per_poll: int,
	) -> str:
		"""Return a watermark-ordered poll, including ties at the batch boundary."""
		if not isinstance(rows_per_poll, int) or rows_per_poll <= 0:
			raise ValueError("rows_per_poll must be a positive integer")
		filtered_query = Ingestion._apply_watermark_filter(
			query,
			watermark_value,
			watermark_column,
		)
		# Wrap the query so TOP/ORDER BY apply to the filtered rows
		polling_query = (
			f"SELECT TOP ({rows_per_poll}) WITH TIES * "
			f"FROM ({filtered_query}) AS polled_rows "
			f"ORDER BY {watermark_column}"
		)
		logger.info(
			"Polling %d rows plus boundary ties ordered by %s",
			rows_per_poll,
			watermark_column,
		)
		return polling_query

	@staticmethod
	def read_source_data(
		connector: MSSQLConnector,
		spark_session,
		query: str,
		watermark_value: str,
		watermark_column: str,
		max_retries: int = 3,
		rows_per_poll: int | None = None,
	) -> DataFrame:
		"""Apply the watermark, optionally limit rows per poll, and execute the query."""
		if max_retries < 0:
			raise ValueError("max_retries must be non-negative")
		if rows_per_poll is None:
			filtered_query = Ingestion._apply_watermark_filter(
				query,
				watermark_value,
				watermark_column,
			)
		else:
			filtered_query = Ingestion._build_polling_query(
				query,
				watermark_value,
				watermark_column,
				rows_per_poll,
			)
		for attempt in range(max_retries + 1):
			try:
				logger.info(
					"Reading SQL Server query (attempt %d/%d)",
					attempt + 1,
					max_retries + 1,
				)
				dataframe = connector.execute_query(spark_session, filtered_query)
				row_count = dataframe.count()
				logger.info(
					"Data read from SQL Server successfully: %d rows",
					row_count,
				)
				return dataframe
			except (ProgrammingError, IntegrityError) as error:
				raise RuntimeError(f"Failed to read SQL Server query: {error}") from error
			except OperationalError as error:
				retryable = True
			except DatabaseError as error:
				error_message = str(error)
				retryable = "1205" in error_message or "deadlock" in error_message.lower()
			except Exception as error:
				retryable = True

			if not retryable or attempt >= max_retries:
				raise RuntimeError(
					f"Failed to read SQL Server query after {attempt + 1} attempts: {error}"
				) from error
			wait_time = 2 ** attempt
			logger.warning(
				"Query attempt %d failed: %s. Retrying in %d seconds",
				attempt + 1,
				error,
				wait_time,
			)
			time.sleep(wait_time)

	@staticmethod
	def add_partition_columns(
		dataframe: DataFrame,
		derived_from: str,
		partition_keys: tuple[str],
	) -> DataFrame:
		"""Derive requested date partition columns from a date or timestamp column."""
		logger.info(
			"Adding partition columns %s from timestamp column %s",
			partition_keys,
			derived_from,
		)
		if not partition_keys or any(
			key not in {"year", "month", "day"} for key in partition_keys
		):
			raise ValueError("partition_keys must contain only year, month, or day")
		if len(set(partition_keys)) != len(partition_keys):
			raise ValueError("partition_keys must not contain duplicates")

		fields = {field.name: field for field in dataframe.schema.fields}
		derived_from_field = fields.get(derived_from)
		if derived_from_field is None:
			raise ValueError(f"Source view must contain {derived_from}")
		if derived_from_field.dataType.simpleString() not in {
			"date",
			"timestamp",
			"timestamp_ntz",
		}:
			raise ValueError(
				f"{derived_from} must be date, timestamp, or timestamp_ntz"
			)

		if dataframe.filter(col(derived_from).isNull()).limit(1).count():
			raise ValueError(f"{derived_from} contains null values")

		partition_expressions = {
			"year": year(col(derived_from)),
			"month": month(col(derived_from)),
			"day": dayofmonth(col(derived_from)),
		}
		for key in partition_keys:
			dataframe = dataframe.withColumn(key, partition_expressions[key])
		logger.info("Added partition columns: %s", partition_keys)
		return dataframe

	@staticmethod
	def write_if_not_empty(
		dataframe: DataFrame,
		target_uri: str,
		mode: str,
		partition_by: list[str],
	) -> None:
		"""Write a non-empty DataFrame when rows are available."""
		row_count = dataframe.count()
		if row_count == 0:
			logger.info("Source query returned no rows; nothing to write")
			return

		S3Client.write_partitioned_parquets(
			dataframe,
			target_uri,
			mode=mode,
			partition_by=partition_by,
		)
		logger.info("Successfully ingested %d rows", row_count)

	@staticmethod
	def add_metadata_columns(
		dataframe: DataFrame,
		source_system: str,
	) -> DataFrame:
		"""Add required metadata describing the ingestion batch and source."""
		if not isinstance(source_system, str) or not source_system.strip():
			raise ValueError("Source system must be a non-empty string")

		ingest_run_id = getResolvedOptions(sys.argv, ["JOB_RUN_ID"])["JOB_RUN_ID"]
		return (
			dataframe
			.withColumn("_pipeline_run_id", lit(ingest_run_id))
			.withColumn("_ingest_ts", current_timestamp())
			.withColumn("_source_system", lit(source_system.strip()))
		)


def main() -> None:
	"""Poll AP and CPAR proportionally, validate, and write each view to S3."""
	args = getResolvedOptions(sys.argv, ["JOB_NAME"])
	write_mode = 'append'
	batch_size = 1000
	partition_keys = ("year", "month")
	source_settings = {
		"ap": {
			"schema_name": "dbo",
			"schema_uri": "s3://schema-registry/your-bucket/ap/v1.avsc",
			"namespace": "your-bucket",
			"dataset": "ap",
			"watermark_column": "event_timestamp",
			"target_s3_uri": "s3://aerospace/ap/bronze",
			"error_s3_uri": "s3://aerospace/ap/quarantine/stage=ingest/",
		},
		"cpar": {
			"schema_name": "dbo",
			"schema_uri": "s3://schema-registry/your-bucket/cpar/v1.avsc",
			"namespace": "your-bucket",
			"dataset": "cpar",
			"watermark_column": "event_timestamp",
			"target_s3_uri": "s3://aerospace/cpar/bronze",
			"error_s3_uri": "s3://aerospace/cpar/quarantine/stage=ingest/",
		},
	}

	glue_context = GlueContext(SparkContext.getOrCreate())
	job = Job(glue_context)
	job.init(args["JOB_NAME"], args)

	ingestion = Ingestion()
	s3_client = S3Client()

	host = 'host'
	database_name = 'database'
	user = 'user'
	password = 'password'
	
	mssql_connector = MSSQLConnector(
		host=host,
		database=database_name,
		user=user,
		password=password,
	)
	
	source_polls = []
	for table_name, settings in source_settings.items():
		base_query = f"SELECT * FROM {settings['schema_name']}.{table_name}"
		watermark_value = ingestion.read_watermark()
		pending_rows = ingestion.count_incremental_source_rows(
			mssql_connector,
			glue_context.spark_session,
			base_query,
			watermark_value,
			settings["watermark_column"],
		)
		logger.info("View %s has %d pending rows", table_name, pending_rows)
		if pending_rows <= 0:
			logger.info("Skipping %s: no pending rows", table_name)
			continue
		source_polls.append((table_name, settings, base_query, watermark_value, pending_rows))

	if not source_polls:
		logger.info("No pending rows in any view; nothing to process")
		job.commit()
		return

	total_pending_rows = ingestion.sum_source_row_counts(
		*(poll[4] for poll in source_polls)
	)
	for table_name, settings, base_query, watermark_value, pending_rows in source_polls:
		rows_per_poll = ingestion.calculate_rows_per_poll(
			pending_rows, total_pending_rows, batch_size
		)
		logger.info("View %s allocated %d rows plus boundary ties", table_name, rows_per_poll)
		watermark_column = settings["watermark_column"]
		schema_registry = SchemaRegistry(
			settings["schema_uri"],
			settings["namespace"],
			settings["dataset"],
		)
		source_df = ingestion.read_source_data(
			mssql_connector,
			glue_context.spark_session,
			base_query,
			watermark_value,
			watermark_column,
			rows_per_poll=rows_per_poll,
		).cache()
		try:
			ingestion.process_fail_fast(source_df, schema_registry)
			validated_df = ingestion.validate_data(
				source_df, schema_registry.get_validation_rules()
			).cache()
			try:
				rejected_df = ingestion.filter_invalid_records(validated_df)
				valid_df = ingestion.filter_valid_records(validated_df)
				rejected_count = ingestion.write_rejected_records(
					rejected_df,
					s3_client,
					settings["error_s3_uri"],
				)
				logger.info("View %s rejected %d rows", table_name, rejected_count)
				valid_df = ingestion.add_metadata_columns(valid_df, source_system="mssql")
				partitioned_df = ingestion.add_partition_columns(
					valid_df,
					derived_from=watermark_column,
					partition_keys=partition_keys,
				)
				ingestion.write_if_not_empty(
					partitioned_df,
					settings["target_s3_uri"],
					mode=write_mode,
					partition_by=list(partition_keys),
				)
				new_watermark = ingestion.calculate_new_watermark(source_df, watermark_column)
				if new_watermark is not None:
					logger.info("View %s completed through %s", table_name, new_watermark)
					ingestion.save_watermark(new_watermark)
			finally:
				validated_df.unpersist()
		finally:
			source_df.unpersist()
	
	logger.info("Ingestion completed successfully")
	job.commit()


if __name__ == "__main__":
	main()
