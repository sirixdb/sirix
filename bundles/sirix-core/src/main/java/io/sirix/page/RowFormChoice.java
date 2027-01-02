/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.io.IOStorage;
import io.sirix.node.BytesOut;
import io.sirix.page.pax.VarInt;
import io.sirix.page.row.LabelsBesideRows;
import io.sirix.page.row.RowPageEncoder;
import io.sirix.page.row.RowSizeBound;
import io.sirix.page.row.ShapeAppender;
import io.sirix.settings.Constants;
import org.jspecify.annotations.Nullable;

import java.util.Map;

import static java.util.Objects.requireNonNull;

/**
 * The choice between the two forms of a document page (FMT-265). It never fails a commit because a
 * page does not fit the row form; it does when the page contradicts itself.
 *
 * <p>
 * The rule compares the images of both forms. {@link #write} does that. The writer of a store works on one
 * object for each page it encodes and stops as soon as the answer is certain: what is known of the slotted
 * form before its body can be enough for the row form, and a lower bound of the row form for the slotted one. The answer,
 * the shapes and their accounts are those of {@link #write}.
 */
final class RowFormChoice {

  /** The body of the slotted form counts for one byte for each so many records, before it is made: a power of two. */
  private static final int RECORDS_FOR_A_BYTE = 4;

  /** So many bytes of the slotted form that every page with a row form takes it. */
  private static final long ALWAYS = Long.MAX_VALUE / 16;

  private static final String TOO_LARGE = "the row form takes more than the slotted one";
  private static final String TABLE_FULL = "the shape table is full";

  // Sonar S5164: scratch space of a thread, kept for the life of the thread so that no read or commit
  // allocates it again.
  @SuppressWarnings("java:S5164")
  private static final ThreadLocal<RowFormChoice> SCRATCH = ThreadLocal.withInitial(RowFormChoice::new);

  private final RowPageEncoder encoder = RowPageEncoder.current();
  private final RowSizeBound bound = new RowSizeBound();

  // The page that is being encoded.
  private @Nullable DocumentPageForms forms;
  private DocumentPageForms.@Nullable Rule rule;
  private @Nullable KeyValueLeafPage page;
  private int records;
  private boolean forced;
  private boolean rowsFirst;
  private boolean bounded;
  /** Whether the row form was made, or as much of it as the answer needed, and whether the slotted one was. */
  private boolean encoded;
  private boolean slotted;
  private @Nullable String declined;
  /** The bytes of the image in front of the body. */
  private long front;
  /** The bytes of the slotted form without its body and its regions. */
  private long slottedFront;

  private RowFormChoice() {}

  /**
   * Begin with a page whose records are all in its frame.
   *
   * @param salted whether the page gets a salt
   * @return the choice, which belongs to this thread and has to be given back by {@link #release}, or {@code null}
   *         if the page keeps the slotted form without being asked
   */
  static @Nullable RowFormChoice begin(final KeyValueLeafPage page, final boolean salted) {
    final DocumentPageForms forms = page.documentPageForms();
    if (forms == null || !hasRowForm(page) || hasReferenceWithoutPlace(page.getReferencesMap())) {
      return null;
    }
    final DocumentPageForms.Rule rule = DocumentPageForms.ruleOfTests;
    final int form = rule == null
        ? 0
        : rule.form(page.getPageKey(), page.getRevision());
    if (form < 0) {
      rule.stored(page, false, null, false);
      return null;
    }
    final RowFormChoice choice = SCRATCH.get();
    choice.forms = forms;
    choice.rule = rule;
    choice.page = page;
    choice.forced = form > 0;
    choice.records = page.getCachedPopulatedCount();
    choice.rowsFirst = choice.forced || forms.guess().rowsFirst(choice.records);
    choice.bounded = false;
    choice.encoded = false;
    choice.slotted = false;
    choice.declined = null;
    final Map<Long, PageReference> references = page.getReferencesMap();
    // One pass over the references for both forms.
    final int bytesPerReference = OverflowReferences.bytesPerReference(references.values());
    choice.front = RowPageImage.bytes(page.getPageKey(), page.getRevision(), salted
        ? 1
        : 0, references.size(), bytesPerReference, page.getOlderFragmentChecksums(), 0);
    choice.slottedFront = bytesWithoutBody(page, bytesPerReference, 0);
    return choice;
  }

  /** Whether the row form is made in front of the slotted one, and can still be the answer. */
  boolean isRowsFirst() {
    return rowsFirst && declined == null;
  }

  /** The least size of the row page, to be told what the slotted form finds; {@code null} if it is not needed. */
  @Nullable RowSizeBound bound() {
    // The regions have the texts as they are stored. What they were before a compression, nobody knows there.
    bounded = !rowsFirst && requirePage().getFsstSymbolTable() == null;
    if (!bounded) {
      return null;
    }
    bound.clear();
    return bound;
  }

  /**
   * Whether the page takes the row form already because of what is known of its slotted form. It has no image then, and
   * the shapes are added.
   *
   * @param regionBytes the bytes of its regions and of their number, or fewer
   */
  boolean isCertain(final long regionBytes) {
    if (!encoded && declined == null) {
      declined = encode(Long.MAX_VALUE);
    }
    return declined == null && wouldPay((forced
        ? ALWAYS
        : withLeastBody(slottedFront + regionBytes, records)) - front - encoder.bodyBytes()) && addShapes();
  }

  /**
   * The answer of the rule. If it is yes the shapes are added.
   *
   * @param slottedBytes the bytes of the image of the page in the slotted form
   * @param regionBytes the bytes of its regions and of their number
   */
  boolean takesRows(final long slottedBytes, final long regionBytes) {
    slotted = true;
    if (declined != null) {
      return false;
    }
    final long most = counted(slottedBytes, slottedFront + regionBytes, records) - front;
    if (!encoded) {
      if (bounded && bound.bytes() > most) {
        declined = TOO_LARGE;
        return false;
      }
      declined = encode(most);
      if (declined != null) {
        return false;
      }
    }
    final long saved = most - encoder.bodyBytes();
    if (requireForms().isForSpilledPages()
        ? saved < 0
        : !encoder.paysForShapes(requireForms().shapes(), saved)) {
      declined = TOO_LARGE;
      return false;
    }
    return addShapes();
  }

  private boolean wouldPay(final long saved) {
    return requireForms().isForSpilledPages()
        ? saved >= 0
        : encoder.wouldPayForShapes(requireForms().shapes(), saved);
  }

  private @Nullable String encode(final long mostBytes) {
    encoded = true;
    return encode(encoder, requirePage(), mostBytes, bounded
        ? bound.valueBytes()
        : 0, forced || requireForms().isForSpilledPages()
            ? null
            : requireForms().shapes());
  }

  private boolean addShapes() {
    if (encoder.addShapes(requireForms().shapes())) {
      return true;
    }
    declined = TABLE_FULL;
    if (requireForms().isForSpilledPages()) {
      requireForms().refusePages();
    }
    return false;
  }

  /** Write the image after one of the questions was answered with yes. */
  void write(final BytesOut<?> sink, final long salt) {
    final KeyValueLeafPage current = requirePage();
    final long start = sink.writePosition();
    RowPageImage.write(sink, current.getPageKey(), current.getRevision(), salt, current.getReferencesMap(),
        current.getOlderFragmentChecksums(), encoder);
    if (rule != null) {
      rule.change(current, sink, start, requireForms().shapes());
    }
  }

  /** The page is written, in the row form or not. {@link #release} follows. */
  void end(final boolean rows) {
    requireForms().guess().learn(records, rows);
    requirePage().setStoredAsRows(rows);
    if (rule != null) {
      rule.stored(requirePage(), rows, declined, encoded && slotted);
    }
  }

  /** Forget the page, whether it was written or not. */
  void release() {
    forms = null;
    rule = null;
    page = null;
  }

  private DocumentPageForms requireForms() {
    return requireNonNull(forms);
  }

  private KeyValueLeafPage requirePage() {
    return requireNonNull(page);
  }

  private static boolean hasRowForm(final KeyValueLeafPage page) {
    return page.getIndexType() == IndexType.DOCUMENT;
  }

  /** Whether an overflow page is not in the data file yet, so that the image to be made is never stored. */
  private static boolean hasReferenceWithoutPlace(final Map<Long, PageReference> references) {
    if (!references.isEmpty()) {
      for (final PageReference reference : references.values()) {
        if (reference.getKey() == Constants.NULL_ID_LONG || IOStorage.isSpillKey(reference.getKey())) {
          return true;
        }
      }
    }
    return false;
  }

  /**
   * Write a page in the row form if the rules say so.
   *
   * @param sink gets the image, or nothing
   * @param page the page as it is before it is written: every record in the heap
   * @param salt the salt of the page, 0 for none
   * @param shapes adds the shapes of the page, in the row form only
   * @param slottedBytes the bytes of the image of the page in the slotted form
   * @param knownBytes the bytes of that image without its body
   * @return {@code null} if the image was written, or why the page keeps the slotted form
   * @throws IllegalStateException if the records and the overflow references of the page contradict each
   *         other; nothing may be stored then
   */
  static @Nullable String write(final BytesOut<?> sink, final KeyValueLeafPage page, final long salt, final ShapeAppender shapes, final long slottedBytes,
      final long knownBytes) {
    if (!hasRowForm(page)) {
      return "the index has no row form";
    }
    page.ensureAllChunks();
    final RowPageEncoder encoder = RowPageEncoder.current();
    final String reason = encode(encoder, page, Long.MAX_VALUE, 0, slottedBytes >= ALWAYS
        ? null
        : shapes);
    if (reason != null) {
      return reason;
    }
    final long pageKey = page.getPageKey();
    final Map<Long, PageReference> references = page.getReferencesMap();
    final long bytes = RowPageImage.bytes(pageKey, page.getRevision(), salt, references,
        page.getOlderFragmentChecksums(), encoder.bodyBytes());
    if (!encoder.paysForShapes(shapes, counted(slottedBytes, knownBytes, encoder.records()) - bytes)) {
      return TOO_LARGE;
    }
    if (!encoder.addShapes(shapes)) {
      return TABLE_FULL;
    }
    RowPageImage.write(sink, pageKey, page.getRevision(), salt, references, page.getOlderFragmentChecksums(), encoder);
    return null;
  }

  /**
   * The fields of the slotted form that every page has: page kind, version, flags, revision and index type; header,
   * bitmap and salt; the body with its counts, codec and lengths, of which a chunked one has more; the
   * bitmap and number of the overflow pages; the marker of the symbol table.
   */
  private static final int BYTES_WITHOUT_BODY = 3 + Integer.BYTES + 1 + PageLayout.DISK_HEADER_BITMAP_SIZE
      + (4 * Integer.BYTES + 2) + (Short.BYTES + Integer.BYTES) + Integer.BYTES;

  /**
   * The bytes of the slotted form of a page without its body.
   *
   * @param regionBytes the bytes of its regions and of their number, which every page has
   */
  static long bytesWithoutBody(final KeyValueLeafPage page, final long regionBytes) {
    return bytesWithoutBody(page, OverflowReferences.bytesPerReference(page.getReferencesMap().values()), regionBytes);
  }

  private static long bytesWithoutBody(final KeyValueLeafPage page, final int bytesPerReference, final long regionBytes) {
    final int references = page.getReferencesMap().size();
    return BYTES_WITHOUT_BODY + OlderFragmentChecksums.bytes(page.getOlderFragmentChecksums())
        + VarInt.sizeOfUnsigned(page.getPageKey()) + regionBytes + (references == 0
        ? 0
        : 2 + references * (long) bytesPerReference);
  }

  /**
   * The bytes that the slotted form counts for: a row page and its shapes may take as many.
   *
   * @param slottedBytes the bytes of the image of the page in the slotted form
   * @param knownBytes the bytes of that image without its body
   * @param records the records of the page
   */
  static long counted(final long slottedBytes, final long knownBytes, final int records) {
    return Math.max(slottedBytes, withLeastBody(knownBytes, records));
  }

  private static long withLeastBody(final long knownBytes, final int records) {
    return knownBytes + records / RECORDS_FOR_A_BYTE;
  }

  private static @Nullable String encode(final RowPageEncoder encoder, final KeyValueLeafPage page,
      final long mostBytes, final long valueBytes, final @Nullable ShapeAppender probed) {
    if (page.getPageKey() > RowPageImage.MAX_PAGE_KEY) {
      return "the key of the page is too large";
    }
    LabelsBesideRows beside = null;
    if (page.getSideSlotCount() != 0) {
      beside = encoder.labelsBeside();
      if (!page.addLabelsBesideTo(beside)) {
        return "the page has records beside its heap";
      }
    }
    final String reason = encoder.encode(page.getSlottedPage(), page.getPageKey(), page.getFsstSymbolTable() == null
        ? null
        : page.parsedFsstSymbols(), mostBytes, valueBytes, probed, beside);
    return reason != null
        ? reason
        : compareReferences(page, encoder, beside);
  }

  private static @Nullable String compareReferences(final KeyValueLeafPage page, final RowPageEncoder encoder,
      final @Nullable LabelsBesideRows beside) {
    final long pageKey = page.getPageKey();
    final long[] references = OverflowReferences.slots(pageKey, page.getReferencesMap());
    boolean twice = false;
    for (int recordIndex = 0; recordIndex < encoder.records(); recordIndex++) {
      final int slot = encoder.slot(recordIndex);
      final boolean hasReference = OverflowReferences.has(references, slot);
      if (encoder.hasOverflowValue(recordIndex) && !hasReference) {
        throw new IllegalStateException("The value of slot " + slot + " of page " + pageKey
            + " is in an overflow page, and the page names none");
      }
      twice |= hasReference && !encoder.hasOverflowValue(recordIndex);
    }
    for (int index = 0; beside != null && index < beside.count(); index++) {
      if (!OverflowReferences.has(references, beside.slot(index))) {
        throw new IllegalStateException("Slot " + beside.slot(index) + " of page " + pageKey
            + " has its label beside the heap, and the page names no overflow page for it");
      }
    }
    return twice
        ? "a record is complete and has an overflow page"
        : null;
  }
}
