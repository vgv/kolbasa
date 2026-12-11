package kolbasa.consumer.filter

import io.mockk.confirmVerified
import io.mockk.mockk
import io.mockk.verify
import kolbasa.queue.QueueHelpers
import kolbasa.queue.meta.FieldOption
import kolbasa.queue.meta.MetaField
import kolbasa.utils.ColumnIndex
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNotSame
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.sql.PreparedStatement

internal class ModConditionTest {

    private val longField = MetaField.ofLong("user_id", FieldOption.SEARCH)

    @Test
    fun testToSql() {
        val modExpression = ModCondition(longField, 10, 3)

        val sql = modExpression.toSqlClause()
        assertEquals("mod(${QueueHelpers.generateMetaColumnDbName("user_id")}, ?) = ?", sql)
    }

    @Test
    fun testFillPreparedQuery() {
        val modExpression = ModCondition(longField, 10, 3)

        val preparedStatement = mockk<PreparedStatement>(relaxed = true)
        val column = ColumnIndex()

        // call
        modExpression.toSqlClause()
        modExpression.fillPreparedQuery(preparedStatement, column)

        // check
        verify { preparedStatement.setLong(eq(1), eq(10L)) }
        verify { preparedStatement.setLong(eq(2), eq(3L)) }
        confirmVerified(preparedStatement)
    }

    @Test
    fun testEqualsAndHashCode() {
        val condition1 = ModCondition(longField, 10, 3)
        val condition2 = ModCondition(longField, 10, 3)
        val condition3 = ModCondition(longField, 10, 4)

        assertEquals(condition1, condition2)
        assertEquals(condition1.hashCode(), condition2.hashCode())
        assertNotSame(condition1, condition2)

        assertNotEquals(condition1, condition3)
    }

    @Test
    fun testValidation_SupportedIntegerFields() {
        ModCondition(MetaField.ofByte("b"), 4, 1)
        ModCondition(MetaField.ofShort("s"), 4, 1)
        ModCondition(MetaField.ofInt("i"), 4, 1)
        ModCondition(MetaField.ofLong("l"), 4, 1)
        ModCondition(MetaField.ofBigInteger("bi"), 4, 1)
    }

    @Test
    fun testValidation_NonIntegerField() {
        assertThrows<IllegalArgumentException> { ModCondition(MetaField.ofFloat("f"), 4, 1) }
        assertThrows<IllegalArgumentException> { ModCondition(MetaField.ofDouble("d"), 4, 1) }
        assertThrows<IllegalArgumentException> { ModCondition(MetaField.ofBigDecimal("bd"), 4, 1) }
    }

    @Test
    fun testValidation_ZeroDivisor() {
        assertThrows<IllegalArgumentException> { ModCondition(longField, 0, 0) }
    }

    @Test
    fun testValidation_NegativeDivisorAndAnyRemainder() {
        ModCondition(longField, -4, 1)
        ModCondition(longField, -4, -1)
        ModCondition(longField, 4, -3)
        ModCondition(longField, 4, 10)
    }
}
