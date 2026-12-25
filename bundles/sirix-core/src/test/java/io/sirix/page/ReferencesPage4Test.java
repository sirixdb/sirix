/*
 * Copyright (c) 2023, Sirix Contributors
 *
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *     * Redistributions of source code must retain the above copyright
 *       notice, this list of conditions and the following disclaimer.
 *     * Redistributions in binary form must reproduce the above copyright
 *       notice, this list of conditions and the following disclaimer in the
 *       documentation and/or other materials provided with the distribution.
 *     * Neither the name of the <organization> nor the
 *       names of its contributors may be used to endorse or promote products
 *       derived from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
 * WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
 * DISCLAIMED. IN NO EVENT SHALL <COPYRIGHT HOLDER> BE LIABLE FOR ANY
 * DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
 * (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
 * LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND
 * ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 * (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
 * SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

package io.sirix.page;

import org.junit.jupiter.api.Test;
import io.sirix.page.delegates.ReferencesPage4;


import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;

/**
 * Test the {@link ReferencesPage4}.
 *
 * @author Johannes Lichtenberger
 */
public final class ReferencesPage4Test {

  @Test
  public void testCloneConstructor() {
    final var referencesPage4 = new ReferencesPage4();

    final var pageReference = referencesPage4.getOrCreateReference(0);
    assert pageReference != null;
    pageReference.setLogKey(5);

    final PageFragments pageFragmentKeys = PageFragments.of(1, 200).append(2, 763);

    pageReference.setPageFragments(pageFragmentKeys);

    final var newReferencesPage4 = new ReferencesPage4(referencesPage4);

    assertNotSame(referencesPage4, newReferencesPage4);

    final var copiedPageReference = newReferencesPage4.getOrCreateReference(0);

    assert copiedPageReference != null;
    assertEquals(pageReference.getLogKey(), copiedPageReference.getLogKey());

    final PageFragments copiedPageFragmentKeys = copiedPageReference.getPageFragments();

    assertEquals(copiedPageFragmentKeys.size(), 2);

    assertEquals(pageFragmentKeys.revision(0), copiedPageFragmentKeys.revision(0));
    assertEquals(pageFragmentKeys.revision(1), copiedPageFragmentKeys.revision(1));

    assertEquals(pageFragmentKeys.key(0), copiedPageFragmentKeys.key(0));
    assertEquals(pageFragmentKeys.key(1), copiedPageFragmentKeys.key(1));
  }

  @Test
  public void testCloneConstructorDoesNotAliasPageFragments() {
    final var referencesPage4 = new ReferencesPage4();

    final var pageReference = referencesPage4.getOrCreateReference(0);
    assert pageReference != null;
    pageReference.addPageFragment(1, 200);

    final var clonedPage = new ReferencesPage4(referencesPage4);
    final var clonedReference = clonedPage.getOrCreateReference(0);
    assert clonedReference != null;

    pageReference.addPageFragment(2, 763);
    assertEquals(1, clonedReference.getPageFragments().size(),
        "adding a fragment to the committed page's reference must not leak into the clone");
  }
}
