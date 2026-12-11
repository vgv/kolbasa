package kolbasa.consumer.filter

import kolbasa.queue.meta.*
import kolbasa.utils.ColumnIndex
import java.sql.PreparedStatement

internal data class ModCondition(
    private val field: MetaField<out Number>,
    private val divisor: Long,
    private val remainder: Long
) : Condition() {

    init {
        require(
            field is ByteField ||
                field is ShortField ||
                field is IntField ||
                field is LongField ||
                field is BigIntegerField
        ) {
            "mod requires an integer field: ${field.name}"
        }
        require(divisor != 0L) { "divisor must be non-zero" }
    }

    private val sqlClause = "mod(${field.dbColumnName}, ?) = ?"

    override fun toSqlClause() = sqlClause

    override fun fillPreparedQuery(preparedStatement: PreparedStatement, columnIndex: ColumnIndex) {
        preparedStatement.setLong(columnIndex.nextIndex(), divisor)
        preparedStatement.setLong(columnIndex.nextIndex(), remainder)
    }
}

/**
 * This class must be public because it provides the [Filter.mod] infix method, but it's not intended for
 * direct use by library users. That's why all members of this class are marked by @JvmSynthetic. This makes
 * this class "empty" for Java users. Kotlin users, on the other hand, can't even create an instance of this class
 * because it has an "internal" constructor. So, it's useless for both worlds.
 */
class ModBuilder internal constructor(
    private val field: MetaField<out Number>,
    private val divisor: Long
) {
    /**
     * Completes a `mod` condition by adding the expected remainder.
     *
     * This is the second half of the Kotlin form `field mod divisor eq remainder`, which means SQL
     * `mod(field, divisor) = remainder`. Java callers do not see this method and use [Filter.mod] instead.
     *
     * @param remainder expected remainder
     */
    @JvmSynthetic
    infix fun eq(remainder: Long): Condition = Filter.mod(field, divisor, remainder)

    /**
     * Completes a `mod` condition by adding an `Int` remainder.
     *
     * Convenience overload for Kotlin callers with `Int`-typed variables so they don't have to call `.toLong()`.
     * Java callers do not see this method and use [Filter.mod] instead.
     *
     * @param remainder expected remainder
     */
    @JvmSynthetic
    infix fun eq(remainder: Int): Condition = eq(remainder.toLong())
}
