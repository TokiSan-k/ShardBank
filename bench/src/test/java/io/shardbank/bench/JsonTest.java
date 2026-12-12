package io.shardbank.bench;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The hand-written JSON a result file is made of (ROADMAP 7.5). */
class JsonTest {

    @Test
    @DisplayName("maps keep their order and indent; lists of plain values stay on one line, lists of maps do not")
    void layout() {
        Map<String, Object> inner = new LinkedHashMap<>();
        inner.put("b", 2);
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("z", "first");
        root.put("a", List.of(1, "two", true));
        root.put("maps", List.of(inner));
        root.put("empty", Map.of());
        root.put("none", new ArrayList<>());
        assertThat(Json.write(root)).isEqualTo("""
                {
                  "z": "first",
                  "a": [1, "two", true],
                  "maps": [
                    {
                      "b": 2
                    }
                  ],
                  "empty": {},
                  "none": []
                }
                """);
    }

    @Test
    @DisplayName("numbers: whole decimals without a point, others as Java prints them, NaN and infinity as null")
    void numbers() {
        assertThat(Json.write(Arrays.asList(3.0, 0.25, 1e-4, Long.MAX_VALUE, Double.NaN,
                Double.POSITIVE_INFINITY, null)).strip())
                .isEqualTo("[3, 0.25, 1.0E-4, 9223372036854775807, null, null, null]");
    }

    @Test
    @DisplayName("strings escape quotes, backslashes and control characters, and keep other characters as they are")
    void strings() {
        assertThat(Json.write("say \"hi\"\\ \n\t\u0001 über").strip())
                .isEqualTo("\"say \\\"hi\\\"\\\\ \\n\\t\\u0001 über\"");
    }

    @Test
    @DisplayName("anything else is refused, not written as toString()")
    void refusesOtherTypes() {
        assertThatThrownBy(() -> Json.write(new Object())).isInstanceOf(IllegalArgumentException.class);
    }
}
