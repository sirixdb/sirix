/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ExtensionContext.Namespace;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * The subject of a test class or method is the slotted form of document pages: its regions, its codecs, or what reads
 * them without the page. Every page is stored so while the test runs, whatever FMT-265 says of its records. A test of
 * answers does not need this, for they do not depend on the form (FMT-272).
 */
@Target({ElementType.TYPE, ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
@ExtendWith(SlottedPages.Extension.class)
public @interface SlottedPages {

  /** What of the slotted form the test is about. */
  String value();

  /** Forces the form from in front of the first set-up until all is torn down. */
  final class Extension implements BeforeAllCallback, BeforeEachCallback {
    private static final Namespace NAMESPACE = Namespace.create(SlottedPages.class);

    @Override
    public void beforeAll(final ExtensionContext context) {
      force(context);
    }

    @Override
    public void beforeEach(final ExtensionContext context) {
      force(context);
    }

    private static void force(final ExtensionContext context) {
      final ExtensionContext.Store store = context.getStore(NAMESPACE);
      if (store.get(ForcedForms.class) == null) { // nor has the class around this one
        store.put(ForcedForms.class, ForcedForms.slotted());
      }
    }
  }
}
