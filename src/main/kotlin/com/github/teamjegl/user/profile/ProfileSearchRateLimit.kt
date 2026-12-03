package com.github.teamjegl.user.profile

import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Component
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.support.TransactionTemplate
import java.util.UUID

@Component
class ProfileSearchRateLimit(
    private val jdbc: JdbcClient,
    transactionManager: PlatformTransactionManager,
) {
    private val transaction = TransactionTemplate(transactionManager)

    fun allow(
        userId: UUID,
        address: String,
    ): Boolean {
        jdbc
            .sql("delete from profile_search_budget where window_start < date_trunc('minute', statement_timestamp())")
            .update()

        return transaction.execute { status ->
            val counted =
                jdbc
                    .sql(
                        """
                        insert into profile_search_budget (window_start, subject, requests)
                        values (date_trunc('minute', statement_timestamp()), :ip, 1),
                               (date_trunc('minute', statement_timestamp()), :account, 1)
                        on conflict (window_start, subject) do update
                        set requests = profile_search_budget.requests + 1
                        where profile_search_budget.requests < case when excluded.subject = :ip then :ipLimit else :userLimit end
                        """.trimIndent(),
                    ).param("ip", "ip:$address")
                    .param("account", "user:$userId")
                    .param("ipLimit", IP_LIMIT)
                    .param("userLimit", USER_LIMIT)
                    .update()
            val allowed = counted == 2
            if (!allowed) status.setRollbackOnly()
            allowed
        } == true
    }

    private companion object {
        const val USER_LIMIT = 60
        const val IP_LIMIT = 120
    }
}
