package io.sirix.benchmark;

import com.sun.management.ThreadMXBean;
import io.sirix.index.IndexType;
import io.sirix.index.hot.SparsePartialKeys;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.PageReference;
import java.lang.foreign.*;
import java.lang.invoke.MethodHandle;
import java.lang.management.ManagementFactory;
import java.util.*;
import jdk.incubator.vector.*;

public final class KernelCount {
  interface K { int run(int p); }
  static final MethodHandle MARK;
  static { try { Linker l = Linker.nativeLinker();
    MARK = l.downcallHandle(l.defaultLookup().find("getpriority").get(), FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT));
  } catch (Throwable t) { throw new Error(t); } }
  static int sink; static final int P = 256;
  static int loop(K k, int n) { int s = 0; for (int i = 0; i < n; i++) s += k.run(i & (P - 1)); return s; }
  static void mark(int w, int id) { try { int r = (int) MARK.invokeExact(w, id); } catch (Throwable t) { throw new Error(t); } }
  static LinkedHashMap<String, K> arms = new LinkedHashMap<>();
  static void arm(String n, K k) { arms.put(n, k); }

  public static void main(String[] a) throws Exception {
    final int n = Integer.parseInt(a[0]); final boolean steps = a.length > 1;
    final String only = a.length > 2 ? a[2] : "";
    Random r = new Random(1482);
    byte[] be = new byte[32]; short[] se = new short[32]; int[] ie = new int[32];
    Set<Integer> bs = new HashSet<>(), ss = new HashSet<>(), is = new HashSet<>(); bs.add(0); ss.add(0); is.add(0);
    for (int i = 1; i < n; i++) { int v; do v = r.nextInt(256) & r.nextInt(256); while (!bs.add(v)); be[i] = (byte) v;
      do v = r.nextInt(65536) & r.nextInt(65536); while (!ss.add(v)); se[i] = (short) v;
      do v = r.nextInt() & r.nextInt(); while (!is.add(v)); ie[i] = v; }
    byte[] bk = new byte[P]; short[] sk = new short[P]; int[] ik = new int[P];
    byte[] bq = new byte[P]; short[] sq = new short[P]; int[] iq = new int[P];
    for (int i = 0; i < P; i++) { ik[i] = r.nextInt() | r.nextInt(); sk[i] = (short) ik[i]; bk[i] = (byte) ik[i];
      int e = r.nextInt(n); bq[i] = be[e]; sq[i] = se[e]; iq[i] = ie[e]; }
    SparsePartialKeys<Byte> pb = SparsePartialKeys.forBytes(n); SparsePartialKeys<Short> ps = SparsePartialKeys.forShorts(n); SparsePartialKeys<Integer> pi = SparsePartialKeys.forInts(n);
    for (int i = 0; i < n; i++) { pb.setByteEntry(i, be[i]); ps.setShortEntry(i, se[i]); pi.setIntEntry(i, ie[i]); }
    arm("none", p -> ik[p]);
    arm("subset byte loop", p -> HotPartialKeyKernels.subsetScalar(be, n, bk[p]));
    arm("subset byte branchless", p -> HotPartialKeyKernels.subsetBranchless(be, n, bk[p]));
    arm("subset byte words", p -> HotPartialKeyKernels.subsetWords(be, n, bk[p]));
    arm("subset byte wordsCompress", p -> HotPartialKeyKernels.subsetWordsCompress(be, n, bk[p]));
    arm("subset byte v128", p -> HotPartialKeyKernels.subset128(be, n, bk[p]));
    arm("subset byte v256", p -> HotPartialKeyKernels.subset256(be, n, bk[p]));
    arm("subset byte engine", p -> pb.search(bk[p]));
    arm("subset short loop", p -> HotPartialKeyKernels.subsetScalar(se, n, sk[p]));
    arm("subset short branchless", p -> HotPartialKeyKernels.subsetBranchless(se, n, sk[p]));
    arm("subset short v128", p -> HotPartialKeyKernels.subset128(se, n, sk[p]));
    arm("subset short v256", p -> HotPartialKeyKernels.subset256(se, n, sk[p]));
    arm("subset short engine", p -> ps.search(sk[p]));
    arm("subset int loop", p -> HotPartialKeyKernels.subsetScalar(ie, n, ik[p]));
    arm("subset int branchless", p -> HotPartialKeyKernels.subsetBranchless(ie, n, ik[p]));
    arm("subset int v128", p -> HotPartialKeyKernels.subset128(ie, n, ik[p]));
    arm("subset int v256", p -> HotPartialKeyKernels.subset256(ie, n, ik[p]));
    arm("subset int engine", p -> pi.search(ik[p]));
    arm("equal byte loop", p -> HotPartialKeyKernels.equalScalar(be, n, bq[p]));
    arm("equal byte branchless", p -> HotPartialKeyKernels.equalBranchless(be, n, bq[p]));
    arm("equal byte words", p -> HotPartialKeyKernels.equalWords(be, n, bq[p]));
    arm("equal byte v128", p -> HotPartialKeyKernels.equal128(be, n, bq[p]));
    arm("equal byte v256", p -> HotPartialKeyKernels.equal256(be, n, bq[p]));
    arm("equal short loop", p -> HotPartialKeyKernels.equalScalar(se, n, sq[p]));
    arm("equal short branchless", p -> HotPartialKeyKernels.equalBranchless(se, n, sq[p]));
    arm("equal short v128", p -> HotPartialKeyKernels.equal128(se, n, sq[p]));
    arm("equal short v256", p -> HotPartialKeyKernels.equal256(se, n, sq[p]));
    arm("equal int loop", p -> HotPartialKeyKernels.equalScalar(ie, n, iq[p]));
    arm("equal int branchless", p -> HotPartialKeyKernels.equalBranchless(ie, n, iq[p]));
    arm("equal int v128", p -> HotPartialKeyKernels.equal128(ie, n, iq[p]));
    arm("equal int v256", p -> HotPartialKeyKernels.equal256(ie, n, iq[p]));
    // gather: n extraction bytes out of a 32-byte window
    byte[] pos = new byte[n]; List<Integer> w = new ArrayList<>(); for (int i = 0; i < 32; i++) w.add(i); Collections.shuffle(w, r);
    List<Integer> chosen = new ArrayList<>(w.subList(0, n)); if (n < 32) { chosen.set(0, 0); if (Collections.frequency(chosen, 0) > 1) chosen.set(chosen.lastIndexOf(0), 30); } Collections.sort(chosen);
    if (n == 2) { chosen.set(0, 0); chosen.set(1, 20); }
    for (int i = 0; i < n; i++) pos[i] = (byte) (int) chosen.get(i);
    byte[][] keys = new byte[P][40]; for (byte[] k : keys) r.nextBytes(k);
    VectorShuffle<Byte> sh = HotPartialKeyKernels.shuffle256(pos);
    arm("gather loop", p -> (int) HotPartialKeyKernels.gatherScalar(keys[p], pos));
    arm("gather v256", p -> (int) HotPartialKeyKernels.gather256(keys[p], pos, sh));
    // engine multi-mask node: one bit per extraction byte
    long[] masks = new long[(n + 7) / 8]; for (int i = 0; i < n; i++) masks[i / 8] |= 0x10L << (7 - i % 8) * 8;
    HOTIndirectPage mm = HOTIndirectPage.createMultiNodeMultiMask(1, 1, pos, masks, n, new int[] {0, 1}, new PageReference[] {new PageReference(), new PageReference()}, 1, (short) 3);
    arm("gather engine", p -> mm.computeDensePartialKey(keys[p]));
    // engine leaf lookups, n entries each: byte (random word), and one bit per entry for wider widths
    Arena arena = Arena.ofShared();
    for (String kind : new String[] {"byte", "int"}) {
      HOTLeafPage leaf = new HOTLeafPage(1, 1, IndexType.PROJECTION, arena.allocate(HOTLeafPage.DEFAULT_SIZE), null, new char[HOTLeafPage.MAX_ENTRIES], 0, 0);
      byte[][] lk = new byte[n][]; for (int i = 0; i < n; i++) { int v = kind.equals("byte") ? i : i == 0 ? 0 : 1 << (i - 1); lk[i] = new byte[] {(byte) (v >>> 24), (byte) (v >>> 16), (byte) (v >>> 8), (byte) v}; leaf.put(lk[i], new byte[] {1}); }
      byte[][] lq = new byte[P][]; for (int i = 0; i < P; i++) lq[i] = lk[r.nextInt(n)];
      arm("leaf findEntry " + (kind.equals("byte") ? "byte" : "widest"), p -> leaf.findEntry(lq[p]));
    }
    ThreadMXBean bean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    mark(0, 0);
    int id = 0; List<String> names = new ArrayList<>();
    for (var e : arms.entrySet()) {
      if (!e.getKey().contains(only) && !e.getKey().equals("none")) continue;
      for (int i = 0; i < 60; i++) sink += loop(e.getValue(), 2000);
    }
    for (var e : arms.entrySet()) {
      if (!e.getKey().contains(only) && !e.getKey().equals("none")) continue;
      K k = e.getValue();
      for (int i = 0; i < 20; i++) sink += loop(k, 2000);
      long b0 = bean.getCurrentThreadAllocatedBytes(); sink += loop(k, 8192); long b1 = bean.getCurrentThreadAllocatedBytes();
      long c0 = bean.getCurrentThreadAllocatedBytes(); long c1 = bean.getCurrentThreadAllocatedBytes();
      System.out.println("ALLOC " + id + " " + ((b1 - b0) - (c1 - c0)) / 8192.0 + " " + e.getKey());
      if (steps) { mark(1234, id); sink += loop(k, 32); mark(1235, id); }
      id++;
    }
    System.out.println("PREFERRED " + ByteVector.SPECIES_PREFERRED.vectorBitSize() + " sink " + sink);
  }
}
