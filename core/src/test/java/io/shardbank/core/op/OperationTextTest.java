package io.shardbank.core.op;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** ARCHITECTURE 21's CSV spelling: what PrintLog shows can be pasted back into a scenario. */
class OperationTextTest {

    @Test
    @DisplayName("all six operations format and parse back unchanged")
    void roundTrip() {
        List<Operation> ops = List.of(new Balance(42), new DepositChecking(42, 5), new WriteCheck(42, 25),
                new TransactSavings(42, -3), new SendPayment(42, 4001, 2), new Amalgamate(4001, 42));
        for (Operation op : ops) {
            assertThat(OperationText.parse(OperationText.format(op))).isEqualTo(op);
        }
        assertThat(OperationText.format(new SendPayment(42, 4001, 2))).isEqualTo("SP(42, 4001, 2)");
    }

    @Test
    @DisplayName("case and spacing do not matter")
    void lenient() {
        assertThat(OperationText.parse("  amg ( 1 ,2 ) ")).isEqualTo(new Amalgamate(1, 2));
        assertThat(OperationText.parse("dep(7,0)")).isEqualTo(new DepositChecking(7, 0));
    }

    @Test
    @DisplayName("values the leader must refuse still parse: the harness has to be able to send them")
    void shapeOnly() {
        assertThat(OperationText.parse("WC(99999, -5)")).isEqualTo(new WriteCheck(99999, -5));
        assertThat(OperationText.parse("SP(4, 4, 1)")).isEqualTo(new SendPayment(4, 4, 1));
    }

    @Test
    @DisplayName("a wrong name, a wrong argument count or a non-number is refused with the text in the message")
    void malformed() {
        assertThatThrownBy(() -> OperationText.parse("XFER(1, 2, 3)")).hasMessageContaining("XFER");
        assertThatThrownBy(() -> OperationText.parse("DEP(1)")).hasMessageContaining("takes 2 arguments");
        assertThatThrownBy(() -> OperationText.parse("BAL()")).hasMessageContaining("takes 1 argument");
        assertThatThrownBy(() -> OperationText.parse("DEP(1, five)")).hasMessageContaining("five");
        assertThatThrownBy(() -> OperationText.parse("DEP 1 5")).isInstanceOf(IllegalArgumentException.class);
    }
}
