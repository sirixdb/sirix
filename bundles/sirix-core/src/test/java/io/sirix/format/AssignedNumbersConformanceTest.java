package io.sirix.format;

import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.page.FormatReservations;
import io.sirix.page.PageKind;
import io.sirix.page.RevisionRootPage;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntConsumer;
import java.util.function.IntPredicate;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The table of FMT-300 says what the code says, for each number of the four registries. */
@Verifies("FMT-300")
class AssignedNumbersConformanceTest {

  private static final Path CHAPTER = Path.of("spec", "FMT-disk-format.md");
  private static final int NUMBERS = 64;
  private static final String SLOT_SUFFIX = "_REFERENCE_OFFSET";

  @Test
  @DisplayName("page kinds of the table are those of the code, and a reader refuses every other")
  void pageKinds() throws IOException {
    final Map<Integer, String> constants = new HashMap<>();
    for (final PageKind kind : PageKind.values()) {
      constants.put((int) kind.getID(), kind.name());
    }
    compare(1, constants, FormatReservations::isReservedPageKindId, id -> PageKind.getKind((byte) id));
  }

  @Test
  @DisplayName("record kinds of the table are those of the code, and a reader refuses every other")
  void recordKinds() throws IOException {
    final Map<Integer, String> constants = new HashMap<>();
    for (final NodeKind kind : NodeKind.values()) {
      constants.put((int) kind.getId(), kind.name());
    }
    compare(2, constants, FormatReservations::isReservedNodeKindId, id -> NodeKind.getKind((byte) id));
  }

  @Test
  @DisplayName("index types of the table are those of the code, and a reader refuses every other")
  void indexTypes() throws IOException {
    final Map<Integer, String> constants = new HashMap<>();
    for (final IndexType type : IndexType.values()) {
      constants.put((int) type.getID(), type.name());
    }
    compare(3, constants, FormatReservations::isReservedIndexTypeId, id -> IndexType.getType((byte) id));
  }

  @Test
  @DisplayName("slots of the revision root in the table are those of the code, and a reader refuses every other")
  void revisionRootSlots() throws IOException, IllegalAccessException {
    final Map<Integer, String> constants = new HashMap<>();
    for (final Field field : RevisionRootPage.class.getDeclaredFields()) {
      if (field.getName().endsWith(SLOT_SUFFIX)) {
        field.setAccessible(true);
        final String name = field.getName().replace(SLOT_SUFFIX, "").replace("INDIRECT_", "").replace("_INDEX", "");
        assertEquals(null, constants.put(field.getInt(null), name), "two names for one slot");
      }
    }
    compare(4, constants, id -> id == FormatReservations.RESERVED_REVISION_ROOT_SLOT_ERASURE_LOG
        || id == FormatReservations.RETIRED_REVISION_ROOT_SLOT_1, id -> {
      final BitSet slots = new BitSet();
      slots.set(id);
      FormatReservations.refuseUnassignedRevisionRootSlots(slots);
      if (id >= RevisionRootPage.REVISION_ROOT_PAGE_REFERENCE_COUNT) {
        // The bitmap reader compares with the number of slots before it asks for the unassigned ones.
        throw new IllegalStateException("slot " + id);
      }
    });
  }

  /** {@code closed} is what the code says of a number that is reserved or retired. */
  private static void compare(final int column, final Map<Integer, String> constants, final IntPredicate closed,
      final IntConsumer reader) throws IOException {
    final List<String[]> table = table();
    for (int number = 0; number < NUMBERS; number++) {
      final int id = number;
      final String cell = table.get(number)[column];
      final String name = constants.get(number);
      if (name != null) {
        assertTrue(cell.startsWith('`' + name + '`'), () -> id + " is " + name + " and in the table " + cell);
        assertDoesNotThrow(() -> reader.accept(id), cell);
      } else {
        assertThrows(RuntimeException.class, () -> reader.accept(id), () -> id + " in the table " + cell);
        assertEquals(closed.test(number), cell.startsWith("reserved: ") || cell.equals("retired"), () -> id + " in the table " + cell);
        assertTrue(cell.equals("free") || cell.equals("retired") || cell.equals("not assignable")
            || cell.startsWith("reserved: ") || cell.startsWith("taken: "), cell);
      }
    }
    assertRetired(table, column);
  }

  /** The numbers that FormatReservations calls retired are exactly those the table calls so. */
  private static void assertRetired(final List<String[]> table, final int column) {
    final String prefix = new String[] {"PAGE_KIND_ID_", "NODE_KIND_ID_", "INDEX_TYPE_ID_", "REVISION_ROOT_SLOT_"}[column
        - 1];
    final List<Integer> declared = new ArrayList<>();
    for (final Field field : FormatReservations.class.getDeclaredFields()) {
      if (field.getName().startsWith("RETIRED_" + prefix)) {
        declared.add(Integer.parseInt(field.getName().substring("RETIRED_".length() + prefix.length())));
      }
    }
    final List<Integer> listed = new ArrayList<>();
    for (int number = 0; number < NUMBERS; number++) {
      if (table.get(number)[column].equals("retired")) {
        listed.add(number);
      }
    }
    declared.sort(null);
    assertEquals(declared, listed, "retired numbers");
  }

  /** The rows 0 to 63, in this order, each with the number and its four cells. */
  private static List<String[]> table() throws IOException {
    Path directory = Path.of("").toAbsolutePath();
    while (!Files.isRegularFile(directory.resolve(CHAPTER))) {
      directory = directory.getParent();
    }
    final List<String> lines = Files.readAllLines(directory.resolve(CHAPTER));
    int line = 0;
    while (!lines.get(line).startsWith("| Number | Page kind |")) {
      line++;
    }
    final List<String[]> rows = new ArrayList<>(NUMBERS);
    for (int number = 0; number < NUMBERS; number++) {
      final String[] cells = lines.get(line + 2 + number).substring(2).split(" \\| | \\|$");
      assertEquals(5, cells.length, lines.get(line + 2 + number));
      assertEquals(Integer.toString(number), cells[0], "every number has one row");
      rows.add(cells);
    }
    return rows;
  }
}
