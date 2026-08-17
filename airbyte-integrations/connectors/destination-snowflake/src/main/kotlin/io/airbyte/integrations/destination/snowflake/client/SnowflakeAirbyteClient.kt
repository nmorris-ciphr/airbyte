/*
 * Copyright (c) 2026 Airbyte, Inc., all rights reserved.
 */

package io.airbyte.integrations.destination.snowflake.client

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings
import io.airbyte.cdk.ConfigErrorException
import io.airbyte.cdk.load.command.DestinationStream
import io.airbyte.cdk.load.component.ColumnChangeset
import io.airbyte.cdk.load.component.ColumnType
import io.airbyte.cdk.load.component.TableColumns
import io.airbyte.cdk.load.component.TableOperationsClient
import io.airbyte.cdk.load.component.TableSchema
import io.airbyte.cdk.load.component.TableSchemaEvolutionClient
import io.airbyte.cdk.load.schema.model.StreamTableSchema
import io.airbyte.cdk.load.schema.model.TableName
import io.airbyte.cdk.load.table.ColumnNameMapping
import io.airbyte.cdk.load.util.deserializeToNode
import io.airbyte.integrations.destination.snowflake.schema.SnowflakeColumnManager
import io.airbyte.integrations.destination.snowflake.schema.toSnowflakeCompatibleName
import io.airbyte.integrations.destination.snowflake.spec.SnowflakeConfiguration
import io.airbyte.integrations.destination.snowflake.sql.COUNT_TOTAL_ALIAS
import io.airbyte.integrations.destination.snowflake.sql.QUOTE
import io.airbyte.integrations.destination.snowflake.sql.SnowflakeDataType.NUMBER
import io.airbyte.integrations.destination.snowflake.sql.SnowflakeDataType.NUMERIC_38_9
import io.airbyte.integrations.destination.snowflake.sql.SnowflakeDirectLoadSqlGenerator
import io.airbyte.integrations.destination.snowflake.sql.andLog
import io.airbyte.integrations.destination.snowflake.sql.escapeJsonIdentifier
import io.github.oshai.kotlinlogging.KotlinLogging
import io.micronaut.context.annotation.Value
import jakarta.inject.Singleton
import java.security.MessageDigest
import java.sql.ResultSet
import java.sql.SQLException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import javax.sql.DataSource
import net.snowflake.client.api.exception.SnowflakeSQLException

internal const val DESCRIBE_TABLE_COLUMN_NAME_FIELD = "column_name"
internal const val DESCRIBE_TABLE_COLUMN_TYPE_FIELD = "data_type"

/** Prefix of the table comment used to record the catalog-derived schema fingerprint. */
internal const val SCHEMA_FINGERPRINT_PREFIX = "airbyte-schema:v1:"

/**
 * SHOW commands return at most this many rows. A result of this size may be truncated, so the sync
 * fails rather than treating a possibly incomplete listing as table absence.
 */
internal const val SHOW_TABLES_ROW_CAP = 10_000

/** Must match the affix length used by the configured DefaultTempTableNameGenerator. */
private const val TEMP_TABLE_NAMESPACE_AFFIX_LENGTH = 8

private val log = KotlinLogging.logger {}

/** One row of a batched SHOW TABLES result. */
internal data class TableStatusEntry(val rows: Long, val comment: String?)

@Singleton
@SuppressFBWarnings(value = ["NP_NONNULL_PARAM_VIOLATION"], justification = "kotlin coroutines")
class SnowflakeAirbyteClient(
    private val dataSource: DataSource,
    private val sqlGenerator: SnowflakeDirectLoadSqlGenerator,
    private val snowflakeConfiguration: SnowflakeConfiguration,
    private val columnManager: SnowflakeColumnManager,
    /**
     * Feature flag for the pre-3.10.0 meta column repair in [ensureSchemaMatches]. Off by default:
     * only customers migrating from a pre-direct-load connector version need the repair, and it is
     * enabled for them by setting the env var
     * `AIRBYTE_DESTINATION_SNOWFLAKE_META_COLUMN_REPAIR=true`.
     */
    @Value("\${airbyte.destination.snowflake.meta-column-repair:false}")
    private val metaColumnRepairEnabled: Boolean,
) : TableOperationsClient, TableSchemaEvolutionClient {
    private val databaseName = snowflakeConfiguration.database.toSnowflakeCompatibleName()

    /**
     * Schema fingerprints read from table comments by [batchGatherTableStatus], or written by
     * [ensureSchemaMatches]. Only comments in the [SCHEMA_FINGERPRINT_PREFIX] format are kept; an
     * absent key means "no known fingerprint" (ConcurrentHashMap cannot hold null values).
     */
    internal val lastBatchComments = ConcurrentHashMap<TableName, String>()

    /** Number of ensureSchemaMatches calls skipped because the fingerprint matched. */
    val schemaCheckSkipCount = AtomicLong()

    /** A single batched SHOW TABLES query and the tables whose status it resolves. */
    private data class ShowTablesGroup(
        val namespace: String,
        val sql: String,
        val tables: List<TableName>,
    )

    /**
     * Resolves the status of every final and temp table of [streams] with one SHOW TABLES per final
     * namespace, plus one SHOW TABLES STARTS WITH per temp-table prefix in the internal namespace.
     *
     * The returned map contains every requested table: a status entry when found, or null when a
     * complete listing did not contain that table. SQL errors and potentially truncated listings
     * fail the sync. An exact name wins; otherwise a unique case-insensitive match is accepted.
     * Ambiguous case-insensitive names fail rather than choosing an arbitrary table.
     */
    internal suspend fun batchGatherTableStatus(
        streams: Collection<DestinationStream>
    ): Map<TableName, TableStatusEntry?> {
        val finalTables =
            streams
                .map { stream ->
                    requireNotNull(stream.tableSchema.tableNames.finalTableName) {
                        "Missing final table name for stream ${stream.mappedDescriptor.toPrettyString()}"
                    }
                }
                .toSet()
        val tempTables =
            streams
                .map { stream ->
                    requireNotNull(stream.tableSchema.tableNames.tempTableName) {
                        "Missing temp table name for stream ${stream.mappedDescriptor.toPrettyString()}"
                    }
                }
                .toSet()
        val finalNamespaces = finalTables.map { it.namespace }.toSet()

        val groups =
            (finalTables + tempTables)
                .groupBy { it.namespace }
                .flatMap { (namespace, tables) ->
                    if (namespace in finalNamespaces) {
                        listOf(
                            ShowTablesGroup(
                                namespace,
                                sqlGenerator.showTablesInSchema(namespace),
                                tables
                            )
                        )
                    } else {
                        tempTableGroups(namespace, tables, streams)
                    }
                }

        val result = HashMap<TableName, TableStatusEntry?>()
        groups.forEach { group ->
            val listing = runShowTables(group)
            group.tables.forEach { table ->
                result[table] =
                    listing.lookup(table.name, "$databaseName.${table.toPrettyString()}")
            }
        }

        result.forEach { (table, entry) ->
            val comment = entry?.comment
            if (comment != null && comment.startsWith(SCHEMA_FINGERPRINT_PREFIX)) {
                lastBatchComments[table] = comment
            } else {
                lastBatchComments.remove(table)
            }
        }
        return result
    }

    /**
     * Temp tables live in a shared internal namespace. Their names start with the first and last
     * [TEMP_TABLE_NAMESPACE_AFFIX_LENGTH] characters of the final namespace, so each distinct
     * prefix is listed with SHOW TABLES STARTS WITH. The prefix is verified against the actual temp
     * table name. A naming mismatch fails with table context instead of querying every tenant's
     * temporary tables in the shared schema.
     */
    private fun tempTableGroups(
        namespace: String,
        tables: List<TableName>,
        streams: Collection<DestinationStream>,
    ): List<ShowTablesGroup> {
        val finalNamespaceByTemp =
            streams
                .map { stream ->
                    val names = stream.tableSchema.tableNames
                    names.tempTableName!! to names.finalTableName!!.namespace
                }
                .toMap()

        val prefixes =
            tables.associateWith { table ->
                val finalNamespace =
                    checkNotNull(finalNamespaceByTemp[table]) {
                        "Cannot find the final namespace for temp table $databaseName.${table.toPrettyString()}"
                    }
                val prefix = tempTablePrefix(finalNamespace)
                check(
                    prefix.isNotEmpty() && !prefix.contains(QUOTE) && table.name.startsWith(prefix)
                ) {
                    "Cannot derive a safe temp table prefix for $databaseName.${table.toPrettyString()} " +
                        "from final namespace $finalNamespace"
                }
                prefix
            }

        return prefixes.entries.groupBy({ it.value }, { it.key }).map { (prefix, prefixTables) ->
            ShowTablesGroup(
                namespace,
                sqlGenerator.showTablesStartsWith(prefix, namespace),
                prefixTables
            )
        }
    }

    private fun tempTablePrefix(finalNamespace: String): String {
        val n = TEMP_TABLE_NAMESPACE_AFFIX_LENGTH
        return if (finalNamespace.length <= 2 * n) {
            finalNamespace
        } else {
            finalNamespace.take(n) + finalNamespace.takeLast(n)
        }
    }

    private class ShowTablesListing(private val byName: Map<String, TableStatusEntry>) {
        private val byUppercaseName = byName.entries.groupBy { it.key.uppercase() }

        fun lookup(name: String, tableContext: String): TableStatusEntry? {
            byName[name]?.let {
                return it
            }
            val matches = byUppercaseName[name.uppercase()].orEmpty()
            check(matches.size <= 1) {
                "Ambiguous case-insensitive table metadata for $tableContext: " +
                    "${matches.map { it.key }}; an exact table name is required"
            }
            return matches.singleOrNull()?.value
        }
    }

    /** Read one complete metadata group, or fail with its schema and query context. */
    private fun runShowTables(group: ShowTablesGroup): ShowTablesListing {
        val entries = LinkedHashMap<String, TableStatusEntry>()
        var rowCount = 0
        try {
            dataSource.connection.use { connection ->
                connection.createStatement().use { statement ->
                    statement.executeQuery(group.sql).use { rs ->
                        while (rs.next()) {
                            rowCount++
                            entries.putIfAbsent(
                                rs.getString("name"),
                                TableStatusEntry(rs.getLong("rows"), rs.getString("comment")),
                            )
                        }
                    }
                }
            }
        } catch (e: SQLException) {
            throw IllegalStateException(
                "Cannot discover table metadata in $databaseName.${group.namespace} " +
                    "using query: ${group.sql}",
                e,
            )
        }
        check(rowCount < SHOW_TABLES_ROW_CAP) {
            "Cannot verify complete table metadata in $databaseName.${group.namespace}: " +
                "query returned $rowCount rows at the SHOW limit of $SHOW_TABLES_ROW_CAP; " +
                "refusing a potentially truncated listing. Query: ${group.sql}"
        }
        return ShowTablesListing(entries)
    }

    private data class PendingTempTable(
        val schema: StreamTableSchema,
        val replace: Boolean,
    )

    /**
     * Temporary tables are registered here and materialized by the first write. This avoids
     * creating a table and stage for a stream that receives no records.
     *
     * Each value also acts as that table's initialization lock. It is deliberately removed only
     * after both CREATE TABLE and CREATE STAGE have completed, so concurrent PUTs cannot race ahead
     * of stage creation.
     */
    private val pendingTempTables = ConcurrentHashMap<TableName, PendingTempTable>()

    override suspend fun countTable(tableName: TableName): Long? {
        return getTableRowCount(tableName)
    }

    /** Used by CHECK, where the exact post-write count is part of the connectivity assertion. */
    fun exactCountTable(tableName: TableName): Long {
        return dataSource.connection.use { connection ->
            val statement = connection.createStatement()
            statement.use {
                val resultSet = it.executeQuery(sqlGenerator.countTable(tableName))

                if (resultSet.next()) {
                    resultSet.getLong(COUNT_TOTAL_ALIAS)
                } else {
                    0L
                }
            }
        }
    }

    override suspend fun tableExists(table: TableName): Boolean = getTableRowCount(table) != null

    /**
     * Reads Snowflake's table metadata rather than executing SELECT COUNT(*). Initial status only
     * needs to distinguish missing, empty, and non-empty tables; it does not need an exact count.
     */
    private fun getTableRowCount(table: TableName): Long? =
        dataSource.connection.use { connection ->
            val statement =
                connection.prepareStatement(
                    """
                    show tables
                    like ?
                    in schema "$databaseName"."${table.namespace}"
                    """
                        .trimIndent(),
                )
            statement.setString(1, table.name)
            statement.use {
                val resultSet = it.executeQuery()
                if (resultSet.next()) resultSet.getLong("rows") else null
            }
        }

    override suspend fun namespaceExists(namespace: String): Boolean {
        return dataSource.connection.use { connection ->
            val statement =
                connection.prepareStatement(
                    """
                        SELECT COUNT(*) > 0 AS SCHEMA_EXISTS
                        FROM "$databaseName".INFORMATION_SCHEMA.SCHEMATA
                        WHERE SCHEMA_NAME = ?
                    """
                        .andLog(),
                )

            // When querying information_schema, snowflake needs the "true" schema name,
            // so we unescape it here.
            val unescapedNamespace = namespace.replace("\"\"", "\"")
            statement.setString(1, unescapedNamespace)

            statement.use {
                val resultSet = it.executeQuery()
                resultSet.use { rs ->
                    if (rs.next()) {
                        rs.getBoolean("SCHEMA_EXISTS")
                    } else {
                        false
                    }
                }
            }
        }
    }

    override suspend fun createNamespace(namespace: String) {
        try {
            // Check if the schema exists first
            val schemaExistsResult = namespaceExists(namespace)

            if (!schemaExistsResult) {
                // Create the schema only if it doesn't exist
                execute(sqlGenerator.createNamespace(namespace))
            }
        } catch (e: SnowflakeSQLException) {
            handleSnowflakePermissionError(e)
        }
    }

    override suspend fun createTable(
        stream: DestinationStream,
        tableName: TableName,
        columnNameMapping: ColumnNameMapping,
        replace: Boolean,
    ) {
        createTableAndStage(tableName, stream.tableSchema, replace)
    }

    override suspend fun createTempTable(
        stream: DestinationStream,
        tableName: TableName,
        columnNameMapping: ColumnNameMapping,
        replace: Boolean
    ) {
        pendingTempTables[tableName] = PendingTempTable(stream.tableSchema, replace)
    }

    override suspend fun overwriteTable(sourceTableName: TableName, targetTableName: TableName) {
        // Truncate/overwrite modes must still replace the target with an empty table when the
        // source emits zero records, so materialize the deferred source before overwriting.
        materializePendingTempTable(sourceTableName)

        // Check if the target table exists by trying to count its rows
        val targetExists = countTable(targetTableName) != null

        log.info {
            "overwriteTable: source=${sourceTableName.toPrettyString()}, target=${targetTableName.toPrettyString()}, targetExists=$targetExists"
        }

        if (targetExists) {
            // If target exists, use CLONE for efficiency
            log.info { "Using CLONE operation since target table exists" }
            execute(sqlGenerator.cloneTableWith(sourceTableName, targetTableName))
            execute(sqlGenerator.dropTable(sourceTableName))
        } else {
            // If target doesn't exist, rename source to target
            log.info { "Using RENAME operation since target table doesn't exist" }
            // Drop target if it somehow exists (defensive programming)
            try {
                execute(sqlGenerator.dropTable(targetTableName))
                log.info { "Dropped existing target table before rename" }
            } catch (e: Exception) {
                // Table doesn't exist, which is expected
                log.debug { "Target table doesn't exist to drop (expected): ${e.message}" }
            }
            execute(sqlGenerator.renameTable(sourceTableName, targetTableName))
        }
    }

    override suspend fun copyTable(
        columnNameMapping: ColumnNameMapping,
        sourceTableName: TableName,
        targetTableName: TableName,
    ) {
        if (isPendingTempTable(sourceTableName)) {
            log.info {
                "Skipping copy from unmaterialized empty temp table ${sourceTableName.toPrettyString()}"
            }
            return
        }

        // Get all column names from the mapping (both meta columns and user columns)
        val columnNames = buildSet {
            // Add Airbyte meta columns (using uppercase constants)
            addAll(columnManager.getMetaColumnNames())
            // Add user columns from mapping
            addAll(columnNameMapping.values)
        }

        execute(sqlGenerator.copyTable(columnNames, sourceTableName, targetTableName))
    }

    override suspend fun upsertTable(
        stream: DestinationStream,
        columnNameMapping: ColumnNameMapping,
        sourceTableName: TableName,
        targetTableName: TableName,
    ) {
        if (isPendingTempTable(sourceTableName)) {
            log.info {
                "Skipping upsert from unmaterialized empty temp table ${sourceTableName.toPrettyString()}"
            }
            return
        }

        // Dedup + truncate can upsert into a second deferred temporary table. It must exist before
        // the MERGE starts whenever the source actually contains records.
        materializePendingTempTable(targetTableName)
        execute(sqlGenerator.upsertTable(stream.tableSchema, sourceTableName, targetTableName))
    }

    override suspend fun dropTable(tableName: TableName) {
        if (discardPendingTempTable(tableName)) {
            log.info {
                "Skipping drop of unmaterialized empty temp table ${tableName.toPrettyString()}"
            }
            return
        }
        execute(sqlGenerator.dropTable(tableName))
    }

    override suspend fun ensureSchemaMatches(
        stream: DestinationStream,
        tableName: TableName,
        columnNameMapping: ColumnNameMapping,
    ) {
        /*
         * If legacy raw tables are in use, there is nothing to ensure in schema, as raw mode
         * uses a fixed schema that is not based on the catalog/incoming record.  Otherwise,
         * ensure that the destination schema is in sync with any changes.
         */
        if (snowflakeConfiguration.legacyRawTablesOnly) {
            createSnowflakeStage(tableName)
            if (metaColumnRepairEnabled) {
                repairMissingMetaColumns(tableName, getColumnsFromDb(tableName).keys)
            }
            return
        }

        /*
         * The final table's comment records the fingerprint of the catalog-derived schema that was
         * last reconciled into it. Quiet streams whose temp tables remain unmaterialized may reuse
         * that marker. It is not a fresh inspection of the physical table: a column dropped outside
         * Airbyte is repaired when records arrive or the catalog schema changes.
         */
        val names = stream.tableSchema.tableNames
        val expected = computeFingerprint(computeSchema(stream, columnNameMapping))
        val isFinalTable = tableName == names.finalTableName
        if (
            isFinalTable &&
                !metaColumnRepairEnabled &&
                names.tempTableName?.let { isPendingTempTable(it) } == true &&
                lastBatchComments[tableName] == expected
        ) {
            schemaCheckSkipCount.incrementAndGet()
            log.info {
                "Skipping schema check for ${tableName.toPrettyString()}: schema fingerprint $expected matches and no records were written"
            }
            return
        }

        createSnowflakeStage(tableName)
        super.ensureSchemaMatches(stream, tableName, columnNameMapping)

        if (isFinalTable && lastBatchComments[tableName] != expected) {
            val message =
                "Cannot record schema fingerprint on $databaseName.${tableName.toPrettyString()} " +
                    "after schema reconciliation"
            try {
                execute(sqlGenerator.commentOnTable(tableName, expected))
            } catch (e: ConfigErrorException) {
                throw ConfigErrorException(message, e)
            } catch (e: SQLException) {
                throw IllegalStateException(message, e)
            }
            lastBatchComments[tableName] = expected
        }
    }

    /**
     * Deterministic fingerprint of a table schema: [SCHEMA_FINGERPRINT_PREFIX] followed by the
     * first 16 hex chars of SHA-256 over `name|type|nullable` lines, sorted by column name.
     */
    internal fun computeFingerprint(schema: TableSchema): String {
        val canonical =
            schema.columns.entries
                .sortedBy { it.key }
                .joinToString("\n") { (name, type) -> "$name|${type.type}|${type.nullable}" }
        val digest =
            MessageDigest.getInstance("SHA-256").digest(canonical.toByteArray(Charsets.UTF_8))
        val hex = digest.joinToString("") { "%02x".format(it) }
        return SCHEMA_FINGERPRINT_PREFIX + hex.take(16)
    }

    override suspend fun discoverSchema(tableName: TableName): TableSchema {
        if (metaColumnRepairEnabled) {
            // With the repair enabled, getColumnsFromDb also returns the airbyte meta columns:
            // add any that are missing, then keep them out of the diff (computeSchema excludes
            // them, and the CDK requires discoverSchema to match).
            val allColumns = getColumnsFromDb(tableName)
            repairMissingMetaColumns(tableName, allColumns.keys)
            return TableSchema(allColumns.filterKeys { it !in columnManager.getMetaColumnNames() })
        }
        return TableSchema(getColumnsFromDb(tableName))
    }

    /**
     * Tables created by connector versions prior to 3.10.0 lack the `_airbyte_meta` and
     * `_airbyte_generation_id` columns, and the migration that used to add them was removed in the
     * 4.0.0 direct-load rewrite. The schema diff can't repair them either, because [discoverSchema]
     * and [computeSchema] both exclude the meta columns. So, when the feature flag is enabled,
     * [getColumnsFromDb] returns the meta columns too and this repair runs from [discoverSchema]
     * (typed mode) or [ensureSchemaMatches] (raw mode), reusing that single DESCRIBE TABLE fetch.
     */
    private fun repairMissingMetaColumns(tableName: TableName, existingColumns: Set<String>) {
        val missingMetaColumns =
            columnManager.getMetaColumns().filterKeys { metaColumn ->
                // Case-insensitive: raw mode uses lowercase names, schema mode uppercase, and
                // QUOTED_IDENTIFIERS_IGNORE_CASE accounts may store either case.
                existingColumns.none { it.equals(metaColumn, ignoreCase = true) }
            }
        if (missingMetaColumns.isNotEmpty()) {
            log.info {
                "Table ${tableName.toPrettyString()} is missing Airbyte meta columns " +
                    "${missingMetaColumns.keys} (likely created by a pre-direct-load connector " +
                    "version); adding them"
            }
            sqlGenerator.addMetaColumns(tableName, missingMetaColumns).forEach { execute(it) }
        }
    }

    override fun computeSchema(
        stream: DestinationStream,
        columnNameMapping: ColumnNameMapping,
    ): TableSchema {
        return TableSchema(stream.tableSchema.columnSchema.finalSchema)
    }

    override suspend fun applyChangeset(
        stream: DestinationStream,
        columnNameMapping: ColumnNameMapping,
        tableName: TableName,
        expectedColumns: TableColumns,
        columnChangeset: ColumnChangeset,
    ) {
        if (
            columnChangeset.columnsToAdd.isNotEmpty() ||
                columnChangeset.columnsToChange.isNotEmpty()
        ) {
            log.info { "Summary of the table alterations:" }
            log.info { "Added columns: ${columnChangeset.columnsToAdd}" }
            log.info { "Modified columns: ${columnChangeset.columnsToChange}" }
            sqlGenerator
                .alterTable(
                    tableName,
                    columnChangeset.columnsToAdd,
                    columnChangeset.columnsToChange,
                )
                .forEach { execute(it) }
        }
    }

    internal fun getColumnsFromDb(tableName: TableName): Map<String, ColumnType> {
        try {
            val sql =
                sqlGenerator.describeTable(
                    schemaName = tableName.namespace,
                    tableName = tableName.name,
                )
            dataSource.connection.use { connection ->
                val statement = connection.createStatement()
                return statement.use {
                    val rs: ResultSet = it.executeQuery(sql)
                    val columnsInDb: MutableMap<String, ColumnType> = mutableMapOf()

                    while (rs.next()) {
                        val columnName = escapeJsonIdentifier(rs.getString("name"))

                        // Filter out airbyte columns
                        if (
                            !metaColumnRepairEnabled &&
                                columnManager.getMetaColumnNames().contains(columnName)
                        ) {
                            continue
                        }
                        val dataType = toCanonicalDataType(rs.getString("type"))
                        // yes, this is how we live. The value is, in fact "Y" or "N".
                        val nullable = rs.getString("null?") == "Y"

                        columnsInDb[columnName] = ColumnType(dataType, nullable)
                    }

                    columnsInDb
                }
            }
        } catch (e: SnowflakeSQLException) {
            handleSnowflakePermissionError(e)
        }
    }

    override suspend fun getGenerationId(tableName: TableName): Long =
        try {
            dataSource.connection.use { connection ->
                val statement = connection.createStatement()
                statement.use {
                    val resultSet = it.executeQuery(sqlGenerator.getGenerationId(tableName))
                    if (resultSet.next()) {
                        /*
                         * When we retrieve the column names from the database, they are in unescaped
                         * format.  In order to make sure these strings will match any column names
                         * that we have formatted in-memory, re-apply the escaping.
                         */
                        resultSet.getLong(columnManager.getGenerationIdColumnName())
                    } else {
                        log.warn {
                            "No generation ID found for table ${tableName.toPrettyString()}, returning 0"
                        }
                        0L
                    }
                }
            }
        } catch (e: Exception) {
            log.error(e) {
                "Failed to retrieve the generation ID for table ${tableName.toPrettyString()}"
            }
            // Return 0 if we can't get the generation ID (similar to ClickHouse approach)
            0L
        }

    fun createSnowflakeStage(tableName: TableName) {
        execute(sqlGenerator.createSnowflakeStage(tableName))
    }

    fun putInStage(tableName: TableName, tempFilePath: String) {
        materializePendingTempTable(tableName)
        execute(sqlGenerator.putInStage(tableName, tempFilePath))
    }

    private fun createTableAndStage(
        tableName: TableName,
        tableSchema: StreamTableSchema,
        replace: Boolean,
    ) {
        execute(sqlGenerator.createTable(tableName, tableSchema, replace))
        execute(sqlGenerator.createSnowflakeStage(tableName))
    }

    /**
     * Materializes a deferred table exactly once. Callers that arrive during initialization wait
     * for table and stage creation to finish before continuing.
     */
    private fun materializePendingTempTable(tableName: TableName): Boolean {
        val pending = pendingTempTables[tableName] ?: return false
        synchronized(pending) {
            if (pendingTempTables[tableName] !== pending) {
                return false
            }
            createTableAndStage(tableName, pending.schema, pending.replace)
            pendingTempTables.remove(tableName, pending)
            return true
        }
    }

    /** Waits for in-flight materialization before deciding whether a table is still deferred. */
    private fun isPendingTempTable(tableName: TableName): Boolean {
        val pending = pendingTempTables[tableName] ?: return false
        synchronized(pending) { return pendingTempTables[tableName] === pending }
    }

    private fun discardPendingTempTable(tableName: TableName): Boolean {
        val pending = pendingTempTables[tableName] ?: return false
        synchronized(pending) { return pendingTempTables.remove(tableName, pending) }
    }

    fun copyFromStage(tableName: TableName, filename: String, columnNames: List<String>) {
        execute(sqlGenerator.copyFromStage(tableName, filename, columnNames))
    }

    fun describeTable(tableName: TableName): LinkedHashMap<String, String> =
        try {
            dataSource.connection.use { connection ->
                val statement = connection.createStatement()
                return statement.use {
                    val resultSet = it.executeQuery(sqlGenerator.showColumns(tableName))
                    val columns = linkedMapOf<String, String>()
                    while (resultSet.next()) {
                        val columnName = resultSet.getString(DESCRIBE_TABLE_COLUMN_NAME_FIELD)
                        // this is... incredibly annoying. The resultset will give us a string like
                        // `{"type":"VARIANT","nullable":true}`.
                        // So we need to parse that JSON, and then fetch the actual thing we care
                        // about.
                        // Also, some of the type names aren't the ones we're familiar with (e.g.
                        // `FIXED` for numeric columns),
                        // so the output here is not particularly ergonomic.
                        val columnType =
                            resultSet
                                .getString(DESCRIBE_TABLE_COLUMN_TYPE_FIELD)
                                .deserializeToNode()["type"]
                                .asText()
                        columns[columnName] = columnType
                    }
                    columns
                }
            }
        } catch (e: SnowflakeSQLException) {
            handleSnowflakePermissionError(e)
        }

    internal fun execute(query: String): ResultSet =
        try {
            dataSource.execute(query)
        } catch (e: SnowflakeSQLException) {
            handleSnowflakePermissionError(e)
        }

    /**
     * Checks if a SnowflakeSQLException is related to permissions and wraps it as a
     * ConfigErrorException. Otherwise, rethrows the original exception.
     */
    private fun handleSnowflakePermissionError(e: SnowflakeSQLException): Nothing {
        val errorMessage = e.message?.lowercase() ?: ""

        // Check for known permission-related error patterns
        when {
            errorMessage.contains("current role has no privileges on it") -> {
                throw ConfigErrorException(e.message ?: "Permission error", e)
            }
            else -> {
                // Not a known permission error, rethrow as-is
                throw e
            }
        }
    }
}

fun DataSource.execute(query: String): ResultSet =
    this.connection.use { connection ->
        connection.createStatement().use { it.executeQuery(query) }
    }

/** NUMBER, NUMERIC and DECIMAL are synonyms in Snowflake */
private val NUMBER_TYPE_SYNONYMS = setOf("NUMBER", "NUMERIC", "DECIMAL")
private val SCALE_REGEX = Regex("""\(\s*\d+\s*,\s*(\d+)\s*\)""")

/** Reduces a data type (e.g. `VARCHAR(16777216)`) to the canonical type name (VARCHAR) */
internal fun toCanonicalDataType(dataType: String): String {
    val baseName = dataType.takeWhile { char -> char != '(' }
    if (baseName.uppercase() !in NUMBER_TYPE_SYNONYMS) {
        return baseName
    }
    val scale =
        SCALE_REGEX.find(dataType)?.groupValues?.get(1)?.toIntOrNull()
            ?: throw IllegalArgumentException(
                "Expected NUMBER type with explicit precision and scale, but got: $dataType",
            )
    return if (scale > 0) NUMERIC_38_9.typeName else NUMBER.typeName
}
