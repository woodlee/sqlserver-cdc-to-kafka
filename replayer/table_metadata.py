import itertools
from datetime import datetime
from typing import Any, Dict, List, Mapping, Optional, Tuple

import ctds
import pyodbc

from .logging_config import get_logger
from .models import OrderedOperation, ReplayConfig
from .utils import parse_sql_default, quote_fq_table_name, quote_identifier, sanitize_for_temp_table_name

# Map SQL Server data types to pyodbc SQL type constants for setinputsizes().
# This prevents implicit type conversions (CONVERT_IMPLICIT) in SQL Server execution plans—
# most critically, pyodbc's default of sending Python str as NVARCHAR when the column is VARCHAR.
# Simple map for fixed-size types where ColumnSize=0 is fine (the driver knows the width).
_PYODBC_TYPE_MAP: Dict[str, int] = {
    'bit': pyodbc.SQL_BIT,
    'tinyint': pyodbc.SQL_TINYINT,
    'smallint': pyodbc.SQL_SMALLINT,
    'int': pyodbc.SQL_INTEGER,
    'bigint': pyodbc.SQL_BIGINT,
    'float': pyodbc.SQL_DOUBLE,
    'real': pyodbc.SQL_REAL,
    'uniqueidentifier': pyodbc.SQL_GUID,
}


def _get_pyodbc_input_size(data_type: str, char_max_length: Optional[int],
                           numeric_precision: Optional[int],
                           numeric_scale: Optional[int],
                           datetime_precision: Optional[int]) -> Optional[tuple]:
    """Map a SQL Server data type to a pyodbc setinputsizes() entry.

    Returns a tuple suitable for one element of the list passed to cursor.setinputsizes(),
    or None to let pyodbc use its default inference for that parameter.
    """
    dt = data_type.lower()

    # Decimal/numeric need explicit precision and scale
    if dt in ('decimal', 'numeric'):
        return (pyodbc.SQL_DECIMAL, numeric_precision or 18, numeric_scale or 0)
    if dt == 'money':
        return (pyodbc.SQL_DECIMAL, 19, 4)
    if dt == 'smallmoney':
        return (pyodbc.SQL_DECIMAL, 10, 4)

    # Date/time types: ODBC Driver 18 always maps SQL_TYPE_TIMESTAMP to datetime2 on the wire,
    # and the SS-specific constant (-150) for legacy datetime isn't supported by pyodbc's
    # setinputsizes. The resulting CONVERT_IMPLICIT (datetime2 param → datetime column) is a
    # parameter-side O(1) conversion, not a per-row column scan, so we just let pyodbc default.
    if dt in ('datetime', 'smalldatetime'):
        return None
    if dt == 'datetime2':
        p = datetime_precision if datetime_precision is not None else 7
        col_size = (20 + p) if p > 0 else 19
        return (pyodbc.SQL_TYPE_TIMESTAMP, col_size, p)
    if dt == 'date':
        return (pyodbc.SQL_TYPE_DATE, 10, 0)

    # Variable-length character types: use LONG variants for MAX (-1) / LOB,
    # otherwise provide ColumnSize so the driver doesn't get 0
    if dt in ('char', 'varchar'):
        if char_max_length == -1:
            return (pyodbc.SQL_LONGVARCHAR,)
        return (pyodbc.SQL_VARCHAR, char_max_length or 1)
    if dt == 'text':
        return (pyodbc.SQL_LONGVARCHAR,)
    if dt in ('nchar', 'nvarchar'):
        if char_max_length == -1:
            return (pyodbc.SQL_WLONGVARCHAR,)
        return (pyodbc.SQL_WVARCHAR, char_max_length or 1)
    if dt == 'ntext':
        return (pyodbc.SQL_WLONGVARCHAR,)

    # Binary types: same MAX handling
    if dt in ('binary', 'varbinary'):
        if char_max_length == -1:
            return (pyodbc.SQL_LONGVARBINARY,)
        return (pyodbc.SQL_VARBINARY, char_max_length or 1)
    if dt == 'image':
        return (pyodbc.SQL_LONGVARBINARY,)

    # Fixed-size types where the driver infers width from the type constant alone
    sql_type = _PYODBC_TYPE_MAP.get(dt)
    if sql_type is not None:
        return (sql_type,)

    return None

logger = get_logger(__name__)


class TableMetadata:
    """Shared table metadata for both backfill and follow modes.

    Encapsulates column information, primary keys, and provides methods for:
    - Converting Kafka message values to database row values
    - Building SQL statements (DELETE, MERGE)
    - Creating temp tables for batch operations
    """

    def __init__(self, config: ReplayConfig, db_conn: ctds.Connection) -> None:
        self.config = config
        self.fq_target_table_name = quote_fq_table_name(config.target_db_table_schema, config.target_db_table_name)
        self.cols_to_not_sync: set[str] = set([c.strip().lower() for c in config.cols_to_not_sync.split(',')])
        self.cols_to_not_sync.discard('')

        # Temp table names (set during create_temp_tables)
        temp_table_base = (f'#replayer_{sanitize_for_temp_table_name(config.target_db_table_schema)}_'
                           f'{sanitize_for_temp_table_name(config.target_db_table_name)}')
        self.delete_temp_table_name: str = temp_table_base + '_delete'
        self.merge_temp_table_name: str = temp_table_base + '_merge'

        # SQL statements (set during create_temp_tables)
        self.delete_stmt: str = ''
        self.merge_stmt: str = ''

        with db_conn.cursor() as cursor:
            # Get primary key fields
            if config.primary_key_fields_override.strip():
                self.primary_key_field_names = [x.strip() for x in config.primary_key_fields_override.split(',')]
            else:
                cursor.execute('''
SELECT [COLUMN_NAME]
FROM [INFORMATION_SCHEMA].[KEY_COLUMN_USAGE]
WHERE OBJECTPROPERTY(OBJECT_ID([CONSTRAINT_SCHEMA] + '.' + QUOTENAME([CONSTRAINT_NAME])), 'IsPrimaryKey') = 1
AND [TABLE_SCHEMA] = :0
AND [TABLE_NAME] = :1
ORDER BY [ORDINAL_POSITION]
                ''', (config.target_db_table_schema, config.target_db_table_name))
                self.primary_key_field_names = [r[0] for r in cursor.fetchall()]

            # Get computed columns
            cursor.execute('''
SELECT name
FROM sys.computed_columns
WHERE OBJECT_SCHEMA_NAME(object_id) = :0
    AND OBJECT_NAME(object_id) = :1
            ''', (config.target_db_table_schema, config.target_db_table_name))
            self.computed_cols: set[str] = {r[0].lower() for r in cursor.fetchall()}

            # Get column metadata
            self.field_names: List[str] = []
            self.datetime_field_names: set[str] = set()
            self.varchar_field_names: set[str] = set()
            self.nvarchar_field_names: set[str] = set()
            self.nullable_column_names: set[str] = set()
            self.column_defaults: Dict[str, Any] = {}
            self.pk_col_specs: List[Tuple[str, str, Optional[int], str]] = []  # (name, type, precision, is_nullable)

            cursor.execute('''
SELECT [COLUMN_NAME]
    , [DATA_TYPE]
    , COALESCE([CHARACTER_MAXIMUM_LENGTH], [DATETIME_PRECISION]) AS [PRECISION_SPEC]
    , [IS_NULLABLE]
    , [COLUMN_DEFAULT]
FROM [INFORMATION_SCHEMA].[COLUMNS]
WHERE [TABLE_SCHEMA] = :0
    AND [TABLE_NAME] = :1
ORDER BY [ORDINAL_POSITION]
            ''', (config.target_db_table_schema, config.target_db_table_name))

            col_specs = {}
            for col_name, col_type, col_precision, col_is_nullable, col_default in cursor.fetchall():
                if col_is_nullable == 'YES':
                    self.nullable_column_names.add(col_name)
                if col_name.lower() in self.cols_to_not_sync or col_name.lower() in self.computed_cols:
                    continue
                self.field_names.append(col_name)
                if col_type.lower().startswith('datetime'):
                    self.datetime_field_names.add(col_name)
                if col_type.lower() in ('char', 'varchar', 'text'):
                    self.varchar_field_names.add(col_name)
                if col_type.lower() in ('nchar', 'nvarchar', 'ntext'):
                    self.nvarchar_field_names.add(col_name)
                self.column_defaults[col_name] = parse_sql_default(col_default)
                col_specs[col_name.lower()] = (col_name, col_type, col_precision, col_is_nullable)

            for pk_col_name in self.primary_key_field_names:
                # We need this to be separate from the `for` above because the ordering of the cols within the PK
                # may differ from those columns' ordering in the table itself:
                self.pk_col_specs.append(col_specs[pk_col_name.lower()])

            # Check for identity column
            cursor.execute('SELECT TOP 1 [name] FROM sys.columns WHERE object_id = OBJECT_ID(:0) AND is_identity = 1',
                          (self.fq_target_table_name,))
            rows = cursor.fetchall()
            self.identity_col_name: Optional[str] = rows and rows[0][0] or None

    def convert_msg_to_row_values(self, msg_val: Mapping[str, Any]) -> List[Any]:
        """Convert a Kafka message value dict to a list of database row values.

        Handles datetime conversion, varchar/nvarchar encoding, missing fields, and None values.
        """
        msg_val = {k.lower(): v for k, v in msg_val.items()}
        vals: List[Any] = []
        for f in self.field_names:
            fl = f.lower()
            if fl not in msg_val:
                if f in self.nullable_column_names:
                    vals.append(None)
                else:
                    vals.append(self.column_defaults[f])
            elif msg_val[fl] is None:
                vals.append(None)
            elif f in self.datetime_field_names:
                dt: datetime = datetime.fromisoformat(msg_val[fl])
                if dt.year < 1753:
                    # FML--something in either CTDS or FreeTDS gets weird when trying to BCP anything earlier
                    # so we're just going to standardize the cutoff for anything before this (which is likely
                    # bad data anyway):
                    dt = datetime(1753, 1, 1, 0, 0, 0)
                vals.append(dt)
            elif f in self.varchar_field_names:
                # The below assumes your DB uses SQL_Latin1_General_CP1_CI_AS collation; if not, you may
                # need to change 'cp1252' to something else.
                vals.append(ctds.SqlVarChar(msg_val[fl].encode('cp1252')))
            elif f in self.nvarchar_field_names:
                # See https://zillow.github.io/ctds/bulk_insert.html#text-columns
                vals.append(ctds.SqlVarChar(msg_val[fl].encode('utf-16le')))
            else:
                vals.append(msg_val[fl])
        return vals

    def convert_msg_key_to_key_values(self, msg_key: Mapping[str, Any]) -> Tuple[Tuple[Any, ...], Tuple[Any, ...]]:
        key_for_python_hashing: List[Any] = []
        key_for_bcp: List[Any] = []
        for f in self.primary_key_field_names:
            if f in self.varchar_field_names:
                kv = msg_key[f].rstrip(' ').lower()
                key_for_python_hashing.append(kv)
                key_for_bcp.append(ctds.SqlVarChar(msg_key[f].encode('cp1252')))
            elif f in self.nvarchar_field_names:
                kv = msg_key[f].rstrip(' ').lower()
                key_for_python_hashing.append(kv)
                key_for_bcp.append(ctds.SqlVarChar(msg_key[f].encode('utf-16le')))
            else:
                key_for_python_hashing.append(msg_key[f])
                key_for_bcp.append(msg_key[f])
        return tuple(key_for_python_hashing), tuple(key_for_bcp)

    def create_temp_tables(self, db_conn: ctds.Connection) -> None:
        """Create the temp tables needed for batch delete and merge operations.

        Also builds the DELETE and MERGE SQL statements.
        """
        with db_conn.cursor() as cursor:
            # Build delete temp table column specs
            delete_temp_table_col_specs: List[str] = []
            for col_name, col_type, col_precision, col_is_nullable in self.pk_col_specs:
                precision = f'({col_precision})' if col_precision is not None else ''
                nullability = '' if col_is_nullable else 'NOT NULL'
                delete_temp_table_col_specs.append(f'{quote_identifier(col_name)} {col_type}{precision} {nullability}')

            pk_cols_sql = ', '.join(quote_identifier(c) for c in self.primary_key_field_names)
            field_list_sql = ', '.join(quote_identifier(c) for c in self.field_names)
            src_field_list_sql = ', '.join(f'src.{quote_identifier(c)}' for c in self.field_names)

            # Create merge temp table
            cursor.execute(f'DROP TABLE IF EXISTS {self.merge_temp_table_name};')
            # Yep, this looks weird--it's a hack to prevent SQL Server from copying over the IDENTITY property
            # of any columns that have it whenever it creates the temp table. https://stackoverflow.com/a/57509258
            cursor.execute(f'SELECT TOP 0 * INTO {self.merge_temp_table_name} FROM {self.fq_target_table_name} '
                           f'UNION ALL SELECT * FROM {self.fq_target_table_name} WHERE 1 <> 1;')
            for c in itertools.chain(self.cols_to_not_sync, self.computed_cols):
                cursor.execute(f'ALTER TABLE {self.merge_temp_table_name} DROP COLUMN {quote_identifier(c)};')

            # Create delete temp table
            cursor.execute(f'DROP TABLE IF EXISTS {self.delete_temp_table_name};')
            cursor.execute(f'''
CREATE TABLE {self.delete_temp_table_name} (
    {",".join(delete_temp_table_col_specs)},
    PRIMARY KEY ({pk_cols_sql})
);
            ''')

            # Build DELETE statement
            delete_join_predicates = ' AND '.join([f'tgt.{quote_identifier(c)} = dtt.{quote_identifier(c)}' for c in self.primary_key_field_names])
            self.delete_stmt = f'''
DELETE tgt WITH (TABLOCK)
FROM {self.fq_target_table_name} AS tgt
INNER JOIN {self.delete_temp_table_name} AS dtt ON ({delete_join_predicates});

TRUNCATE TABLE {self.delete_temp_table_name};
            '''

            # Build MERGE statement
            set_identity_insert = f'SET IDENTITY_INSERT {self.fq_target_table_name} ON; ' \
                if self.identity_col_name else ''
            merge_match_predicates = ' AND '.join([f'tgt.{quote_identifier(c)} = src.{quote_identifier(c)}' for c in self.primary_key_field_names])

            if set(self.field_names) == set(self.primary_key_field_names):
                # If all the table cols are in the PK, only an insert is needed:
                self.merge_stmt = f'''
{set_identity_insert}

INSERT INTO {self.fq_target_table_name} WITH (TABLOCK) ({field_list_sql})
SELECT {src_field_list_sql}
FROM {self.merge_temp_table_name} AS src WITH (TABLOCK)
WHERE NOT EXISTS (
  SELECT 1 FROM {self.fq_target_table_name} AS tgt
  WHERE {merge_match_predicates}
);

TRUNCATE TABLE {self.merge_temp_table_name};
                '''
            else:
                self.merge_stmt = f'''
{set_identity_insert}

UPDATE tgt
SET {", ".join([f'{quote_identifier(x)} = src.{quote_identifier(x)}' for x in self.field_names if x not in self.primary_key_field_names and x != self.identity_col_name])}
FROM {self.fq_target_table_name} AS tgt WITH (TABLOCK)
INNER JOIN {self.merge_temp_table_name} AS src WITH (TABLOCK) ON ({merge_match_predicates});

INSERT INTO {self.fq_target_table_name} WITH (TABLOCK) ({field_list_sql})
SELECT {src_field_list_sql}
FROM {self.merge_temp_table_name} AS src WITH (TABLOCK)
WHERE NOT EXISTS (
  SELECT 1 FROM {self.fq_target_table_name} AS tgt
  WHERE {merge_match_predicates}
);

TRUNCATE TABLE {self.merge_temp_table_name};
                '''

            logger.debug(f"Created temp tables for {self.fq_target_table_name}")


class FollowModeTableMetadata:
    """Table metadata for follow-mode using pyodbc.

    This is a standalone class (not inheriting from TableMetadata) that uses pyodbc
    for database operations. This avoids the ctds/FreeTDS issue where empty strings
    are converted to NULL in parameterized queries.

    Provides operation counters, parameterized INSERT/UPDATE/DELETE statements, and
    methods to prepare OrderedOperations from Kafka messages.
    """

    def __init__(self, config: ReplayConfig, db_conn: Any,
                 allowed_extra_message_values: Optional[set] = None) -> None:
        """Initialize with a pyodbc connection."""
        self.config = config
        self.fq_target_table_name = quote_fq_table_name(config.target_db_table_schema, config.target_db_table_name)
        self.cols_to_not_sync: set[str] = set([c.strip().lower() for c in config.cols_to_not_sync.split(',')])
        self.cols_to_not_sync.discard('')

        # Build per-table set of allowed extra column names (lowercased) from the global triples
        schema_lower = config.target_db_table_schema.strip().lower()
        table_lower = config.target_db_table_name.strip().lower()
        self._allowed_extra_columns: set[str] = set()
        if allowed_extra_message_values:
            for s, t, c in allowed_extra_message_values:
                if s == schema_lower and t == table_lower:
                    self._allowed_extra_columns.add(c)

        self.delete_cnt = 0
        self.upsert_cnt = 0

        # Fetch metadata using pyodbc (uses ? placeholders)
        cursor = db_conn.cursor()
        try:
            # Get primary key fields
            if config.primary_key_fields_override.strip():
                self.primary_key_field_names = [x.strip() for x in config.primary_key_fields_override.split(',')]
            else:
                cursor.execute('''
SELECT [COLUMN_NAME]
FROM [INFORMATION_SCHEMA].[KEY_COLUMN_USAGE]
WHERE OBJECTPROPERTY(OBJECT_ID([CONSTRAINT_SCHEMA] + '.' + QUOTENAME([CONSTRAINT_NAME])), 'IsPrimaryKey') = 1
AND [TABLE_SCHEMA] = ?
AND [TABLE_NAME] = ?
ORDER BY [ORDINAL_POSITION]
                ''', (config.target_db_table_schema, config.target_db_table_name))
                self.primary_key_field_names = [r[0] for r in cursor.fetchall()]

            # Get computed columns
            cursor.execute('''
SELECT name
FROM sys.computed_columns
WHERE OBJECT_SCHEMA_NAME(object_id) = ?
    AND OBJECT_NAME(object_id) = ?
            ''', (config.target_db_table_schema, config.target_db_table_name))
            self.computed_cols: set[str] = {r[0].lower() for r in cursor.fetchall()}

            # Get column metadata
            self.field_names: List[str] = []
            self.datetime_field_names: set[str] = set()
            self.varchar_field_names: set[str] = set()
            self.nvarchar_field_names: set[str] = set()
            self.column_defaults: Dict[str, Any] = {}

            cursor.execute('''
SELECT [COLUMN_NAME]
    , [DATA_TYPE]
    , [CHARACTER_MAXIMUM_LENGTH]
    , [NUMERIC_PRECISION]
    , [NUMERIC_SCALE]
    , [DATETIME_PRECISION]
    , [IS_NULLABLE]
    , [COLUMN_DEFAULT]
FROM [INFORMATION_SCHEMA].[COLUMNS]
WHERE [TABLE_SCHEMA] = ?
    AND [TABLE_NAME] = ?
ORDER BY [ORDINAL_POSITION]
            ''', (config.target_db_table_schema, config.target_db_table_name))

            self._col_pyodbc_type: Dict[str, Optional[tuple]] = {}
            self._all_db_col_names_lower: set[str] = set()

            for col_name, col_type, char_max_len, num_precision, num_scale, dt_precision, _col_is_nullable, col_default in cursor.fetchall():
                self._all_db_col_names_lower.add(col_name.lower())
                if col_name.lower() in self.cols_to_not_sync or col_name.lower() in self.computed_cols:
                    continue
                self.field_names.append(col_name)
                if col_type.lower().startswith('datetime'):
                    self.datetime_field_names.add(col_name)
                if col_type.lower() in ('char', 'varchar', 'text'):
                    self.varchar_field_names.add(col_name)
                if col_type.lower() in ('nchar', 'nvarchar', 'ntext'):
                    self.nvarchar_field_names.add(col_name)
                self.column_defaults[col_name] = parse_sql_default(col_default)
                self._col_pyodbc_type[col_name] = _get_pyodbc_input_size(
                    col_type, char_max_len, num_precision, num_scale, dt_precision)

            # Check for identity column
            cursor.execute('SELECT TOP 1 [name] FROM sys.columns WHERE object_id = OBJECT_ID(?) AND is_identity = 1',
                          (self.fq_target_table_name,))
            rows = cursor.fetchall()
            self.identity_col_name: Optional[str] = rows[0][0] if rows else None
        finally:
            cursor.close()

        if not self._all_db_col_names_lower:
            raise Exception(
                f'Table {self.fq_target_table_name} does not exist or has no columns in the target database.')

        # Build parameterized INSERT statement for 'Insert' CDC operations (pyodbc uses ? placeholders)
        set_identity_insert = f'SET IDENTITY_INSERT {self.fq_target_table_name} ON; ' \
            if self.identity_col_name else ''
        field_list_sql = ', '.join(quote_identifier(c) for c in self.field_names)
        self.insert_stmt = f'''
{set_identity_insert}INSERT INTO {self.fq_target_table_name} ({field_list_sql})
VALUES ({', '.join(['?' for _ in self.field_names])})
'''

        # Build parameterized UPDATE statement for 'PostUpdate' CDC operations
        # SET clause excludes PK columns and identity column; WHERE clause uses PK columns
        self._non_pk_fields = [f for f in self.field_names
                              if f not in self.primary_key_field_names and f != self.identity_col_name]
        if self._non_pk_fields:
            set_clause = ', '.join([f'{quote_identifier(f)} = ?' for f in self._non_pk_fields])
            where_clause = ' AND '.join([f'{quote_identifier(pk)} = ?' for pk in self.primary_key_field_names])
            self.update_stmt: Optional[str] = f'''
UPDATE {self.fq_target_table_name}
SET {set_clause}
WHERE {where_clause}
'''
        else:
            # Table consists entirely of PK columns — UPDATE would have an empty SET clause.
            # Any update is a no-op; callers must check for None before executing.
            self.update_stmt = None
        single_delete_where_predicates = ' AND '.join([f'{quote_identifier(c)} = ?' for c in self.primary_key_field_names])
        self.single_delete_stmt = f'DELETE FROM {self.fq_target_table_name} WHERE {single_delete_where_predicates}'

        # Pre-compute setinputsizes arrays for each statement type to avoid CONVERT_IMPLICIT
        self.insert_input_sizes = [self._col_pyodbc_type.get(f) for f in self.field_names]
        self.delete_input_sizes = [self._col_pyodbc_type.get(f) for f in self.primary_key_field_names]
        self.update_input_sizes = ([self._col_pyodbc_type.get(f) for f in self._non_pk_fields] +
                                   [self._col_pyodbc_type.get(f) for f in self.primary_key_field_names])

        logger.info(f"Follow mode: initialized table metadata for {self.fq_target_table_name}")

    def convert_msg_to_row_values(self, msg_val: Mapping[str, Any]) -> List[Any]:
        """Convert a Kafka message value dict to a list of database row values.

        Handles datetime conversion, missing fields, and None values.
        Unlike the ctds version, pyodbc handles empty strings correctly so no SqlVarChar wrapping needed.
        """
        msg_val = {k.lower(): v for k, v in msg_val.items()}
        vals: List[Any] = []
        for f in self.field_names:
            fl = f.lower()
            if fl not in msg_val:
                vals.append(self.column_defaults[f])
            elif msg_val[fl] is None:
                vals.append(None)
            elif f in self.datetime_field_names:
                dt: datetime = datetime.fromisoformat(msg_val[fl])
                vals.append(dt)
            else:
                vals.append(msg_val[fl])
        return vals

    def prepare_operation(self, msg_key: Dict[Any, Any], msg_val: Dict[Any, Any], offset: int,
                          timestamp: datetime) -> Optional[OrderedOperation]:
        key_val = tuple((msg_key[x] for x in self.primary_key_field_names))
        cdc_operation = msg_val['__operation']
        lsn = msg_val.get('__log_lsn', '')
        command_id = msg_val.get('__command_id', 0)

        if cdc_operation == 'Delete':
            self.delete_cnt += 1
            return OrderedOperation(
                original_topic=self.config.replay_topic,
                cdc_operation=cdc_operation,
                key_val=key_val,
                row_values=[],
                offset=offset,
                timestamp=timestamp,
                lsn=lsn,
                command_id=command_id,
            )
        else:
            # Check for message values that have no corresponding column in the target DB.
            # Internal CDC fields (prefixed with __) are always exempt.
            for msg_field in msg_val:
                msg_field_lower = msg_field.lower()
                if msg_field_lower.startswith('__'):
                    continue
                if (msg_field_lower not in self._all_db_col_names_lower
                        and msg_field_lower not in self._allowed_extra_columns):
                    raise Exception(
                        f'Message for {self.fq_target_table_name} at offset {offset} contains field '
                        f'"{msg_field}" which has no corresponding column in the target DB. '
                        f'Add it to --allowed-extra-message-values as '
                        f'[{self.config.target_db_table_schema}].[{self.config.target_db_table_name}].[{msg_field}] '
                        f'to suppress this check.')
            vals = self.convert_msg_to_row_values(msg_val)
            self.upsert_cnt += 1
            # Capture __updated_fields for PostUpdate operations to enable targeted updates
            updated_fields = msg_val.get('__updated_fields') if cdc_operation == 'PostUpdate' else None
            return OrderedOperation(
                original_topic=self.config.replay_topic,
                cdc_operation=cdc_operation,
                key_val=key_val,
                row_values=vals,
                offset=offset,
                timestamp=timestamp,
                lsn=lsn,
                command_id=command_id,
                updated_fields=updated_fields,
            )

    def build_update_params(self, row_values: List[Any]) -> Tuple[Any, ...]:
        """Reorder row values for UPDATE: non-PK fields first (excluding identity), then PK fields."""
        field_to_val = dict(zip(self.field_names, row_values))
        non_pk_vals = [field_to_val[f] for f in self._non_pk_fields]
        pk_vals = [field_to_val[f] for f in self.primary_key_field_names]
        return tuple(non_pk_vals + pk_vals)

    def build_dynamic_update(self, row_values: List[Any], updated_fields: List[str]) \
            -> Tuple[Optional[str], Tuple[Any, ...], List[Optional[tuple]]]:
        """Build a targeted UPDATE statement that only updates the specified fields.

        This reduces index maintenance overhead by only updating columns that actually changed,
        rather than updating all non-PK columns.

        Returns:
            Tuple of (SQL statement, parameter tuple, setinputsizes list)
        """
        field_to_val = dict(zip(self.field_names, row_values))

        # Filter to only fields that: are in updated_fields, exist in our field list,
        # are not PK fields, and are not the identity column
        fields_to_update = [
            f for f in updated_fields
            if f in field_to_val
            and f not in self.primary_key_field_names
            and f != self.identity_col_name
            and f not in self.cols_to_not_sync
            and f.lower() not in self.computed_cols
        ]

        # If no fields to update (e.g., only PK changed, or table has no non-PK columns), fall back to
        # full update (which may itself be None — callers must check before executing).
        if not fields_to_update:
            return self.update_stmt, self.build_update_params(row_values), self.update_input_sizes

        # Build SET clause with only changed fields
        set_clause = ', '.join([f'{quote_identifier(f)} = ?' for f in fields_to_update])
        where_clause = ' AND '.join([f'{quote_identifier(pk)} = ?' for pk in self.primary_key_field_names])

        stmt = f'''
UPDATE {self.fq_target_table_name}
SET {set_clause}
WHERE {where_clause}
'''
        # Parameters: changed field values first, then PK values
        params = tuple([field_to_val[f] for f in fields_to_update] +
                       [field_to_val[f] for f in self.primary_key_field_names])

        input_sizes = ([self._col_pyodbc_type.get(f) for f in fields_to_update] +
                       [self._col_pyodbc_type.get(f) for f in self.primary_key_field_names])

        return stmt, params, input_sizes

    def log_stats(self) -> None:
        """Log processing statistics."""
        logger.info(f"Follow mode table {self.config.replay_topic}: "
                   f"processed {self.delete_cnt} deletes, {self.upsert_cnt} upserts")
