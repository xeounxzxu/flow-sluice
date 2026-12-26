package io.github.xeounxzxu.flowsluice.kotlin

import io.github.xeounxzxu.flowsluice.ConsumerAdapter
import io.github.xeounxzxu.flowsluice.ConsumptionTarget
import io.github.xeounxzxu.flowsluice.DesiredState
import io.github.xeounxzxu.flowsluice.FlowSluice
import io.github.xeounxzxu.flowsluice.InMemoryPolicyStore
import io.github.xeounxzxu.flowsluice.ObservedState
import java.time.Duration
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

/** True when Kotlin sees the static type of [value] as nullable. Platform types count as nullable. */
private inline fun <reified T> isNullableType(@Suppress("UNUSED_PARAMETER") value: T): Boolean = null is T

class KotlinUsageTest {

    private val target = ConsumptionTarget.of("orders-group", "orders-a")

    /** A user-written adapter: the SPI is implementable from Kotlin with Kotlin collections. */
    private class RecordingAdapter(private val managed: Set<ConsumptionTarget>) : ConsumerAdapter {
        val applied = mutableMapOf<ConsumptionTarget, DesiredState>()

        override fun targets(): Set<ConsumptionTarget> = managed

        override fun converge(desired: Map<ConsumptionTarget, DesiredState>) {
            applied.putAll(desired)
        }

        override fun observe(): Map<ConsumptionTarget, ObservedState> =
            applied.mapValues { (_, state) -> if (state == DesiredState.PAUSED) ObservedState.PAUSED else ObservedState.RUNNING }
    }

    private val adapter = RecordingAdapter(setOf(target))
    private val sluice = FlowSluice(InMemoryPolicyStore(), listOf(adapter), DesiredState.RUNNING, Duration.ofHours(1))

    @Test
    fun `pause and resume read naturally, and a null reason is allowed`() {
        val paused = sluice.pause(target, "alice", null)
        val resumed = sluice.resume(target, "alice", "recovered")

        assertThat(paused.reason).isNull()
        assertThat(resumed.version).isEqualTo(2)
        assertThat("${resumed.target.group}/${resumed.target.destination}").isEqualTo("orders-group/orders-a")
        assertThat(adapter.applied[target]).isEqualTo(DesiredState.RUNNING)
    }

    @Test
    fun `status policy is a Kotlin nullable, not an Optional`() {
        val before = sluice.status().single()
        assertThat(before.policy?.version).isNull()

        sluice.pause(target, "bob", "maintenance")
        val after = sluice.status().single()

        val reasonLength: Int = after.policy?.reason?.length ?: 0
        assertThat(reasonLength).isEqualTo("maintenance".length)
        assertThat(after.policy?.updatedBy).isEqualTo("bob")
        assertThat(after.observed).isEqualTo(ObservedState.PAUSED)
    }

    @Test
    fun `nullability reaches Kotlin through JSpecify`() {
        val policy = sluice.pause(target, "carol", null)

        // Nullable in Java, so nullable in Kotlin.
        assertThat(isNullableType(policy.reason)).isTrue()
        assertThat(isNullableType(policy.updatedBy)).isTrue()
        assertThat(isNullableType(sluice.status().single().policy)).isTrue()
        // Non-null in Java. Without @NullMarked these would be platform types and count as nullable.
        assertThat(isNullableType(policy.target)).isFalse()
        assertThat(isNullableType(policy.target.group)).isFalse()
        assertThat(isNullableType(policy.desiredState)).isFalse()
        assertThat(isNullableType(sluice.status())).isFalse()
    }
}
