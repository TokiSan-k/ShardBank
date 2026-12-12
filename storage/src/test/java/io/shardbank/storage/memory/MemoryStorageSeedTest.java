package io.shardbank.storage.memory;

import io.shardbank.core.types.log.AccountState;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** ROADMAP 3.4: a node seeds exactly its cluster's accounts, once. */
class MemoryStorageSeedTest {

    private final MemoryStorage storage = new MemoryStorage(1);

    @Test
    @DisplayName("seeds exactly the accounts given, which need not be one range")
    void seedsExactlyTheGivenAccounts() {
        storage.seedIfEmpty(List.of(1, 2, 3, 7000), 10, 20);

        assertThat(storage.snapshotAccounts()).containsExactly(
                new AccountState(1, 10, 20), new AccountState(2, 10, 20),
                new AccountState(3, 10, 20), new AccountState(7000, 10, 20));
        assertThat(storage.account(4)).isEmpty();
    }

    @Test
    @DisplayName("a store that already has accounts is left alone - a second call seeds nothing")
    void onlyWhenEmpty() {
        storage.seedIfEmpty(List.of(1, 2), 10, 10);

        storage.seedIfEmpty(List.of(3000, 3001), 10, 10);

        assertThat(storage.snapshotAccounts()).extracting(AccountState::accountId).containsExactly(1, 2);
    }

    @Test
    @DisplayName("the range form is the same thing for firstAccount..lastAccount")
    void rangeForm() {
        storage.seedIfEmpty(5, 7, 10, 10);

        assertThat(storage.snapshotAccounts()).extracting(AccountState::accountId).containsExactly(5, 6, 7);
        assertThatThrownBy(() -> new MemoryStorage(1).seedIfEmpty(7, 5, 10, 10))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
