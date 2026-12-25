package io.sirix.apimanifest;

import java.lang.constant.ClassDesc;
import java.util.Set;

/**
 * A declaration as its class file states it.
 *
 * @param kind groups the members of a type
 * @param key identifies a member in its type, {@code name(ParameterType, ParameterType[])}
 * @param signature the declaration, with type names written by a {@link TypeNames}
 * @param declaring the source name of the type that declares it
 * @param descriptor the erased types, empty for the declaration of a type
 * @param generics the generic signature in the class file, empty when there is none
 * @param exposed the types the signature exposes to a caller, without annotation types
 */
record ApiMember(Kind kind, String key, String signature, String declaring, String descriptor, String generics,
    Set<ClassDesc> exposed) {

  /** The kinds of members, in the order the manifest shows them. */
  enum Kind {
    CONSTRUCTOR, ENUM_CONSTANT, FIELD, METHOD
  }
}
