/* SPDX-License-Identifier: BSD-3-Clause
 * NativeLibraryArtifact client for the libsirix preview (NATIVE-504, NATIVE-507).
 *
 *   client dlopen LIBRARY SYMBOLS-FILE [ABSENT-NAME...]   resolve everything with dlsym
 *   client linked                                         -DSIRIX_CLIENT_LINKED, link-time symbols
 *
 * Every function is called with canary outputs, canary buffers and records, and with input
 * pointers into an unreadable page, so a read of an input ends the process. The oracle is the
 * requirement text, not the facade source. Not a runtime conformance suite: a preview has none.
 */
#include <dlfcn.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>

#include "sirix.h"

#define CANARY UINT64_C(0xA5A5A5A5A5A5A5A5)
#define FILL 0x5A
#define PREVIEW_ABI_VERSION UINT32_C(0x00000001)

static int failures;

static void fail(const char *what, const char *detail) {
  printf("FAIL %s: %s\n", what, detail);
  failures++;
}

#define FUNCTIONS(X) \
  X(sirix_abi_version) X(sirix_capabilities) X(sirix_runtime_create) X(sirix_thread_attach) \
  X(sirix_thread_detach) X(sirix_runtime_destroy) X(sirix_runtime_info) \
  X(sirix_database_create) X(sirix_database_open) X(sirix_resource_create) \
  X(sirix_resource_open) X(sirix_resource_info) X(sirix_read_begin) X(sirix_write_begin) \
  X(sirix_write_json) X(sirix_write_xml) X(sirix_commit) X(sirix_rollback) X(sirix_read_json) \
  X(sirix_read_xml) X(sirix_bitemporal_open) X(sirix_query_prepare) X(sirix_query_bind) \
  X(sirix_query_execute) X(sirix_diff_open) X(sirix_history_open) X(sirix_cursor_read) \
  X(sirix_cursor_item_info) X(sirix_cursor_cancel) X(sirix_handle_close)

/* One pointer per function, typed by the header's own declaration. */
#define DECLARE(name) static __typeof__(&name) p_##name;
FUNCTIONS(DECLARE)

#ifdef SIRIX_CLIENT_LINKED
#define BIND(name) p_##name = &name;
static void bind(int argc, char **argv) {
  (void)argc;
  (void)argv;
  FUNCTIONS(BIND)
}
#else
static void *library;

static void *resolve(const char *name) {
  void *address = dlsym(library, name);
  if (address == NULL) {
    fail("dlsym", name);
  }
  return address;
}

#define BIND(name) p_##name = (__typeof__(&name))resolve(#name);
static void bind(int argc, char **argv) {
  if (argc < 4) {
    fail("usage", "client dlopen LIBRARY SYMBOLS-FILE [ABSENT-NAME...]");
    return;
  }
  library = dlopen(argv[2], RTLD_NOW | RTLD_LOCAL);
  if (library == NULL) {
    fail("dlopen", dlerror());
    return;
  }
  /* The inventory file is the oracle for the export set; the table above only types the calls. */
  FILE *inventory = fopen(argv[3], "r");
  if (inventory == NULL) {
    fail("inventory", argv[3]);
    return;
  }
  char name[256];
  int listed = 0;
  while (fgets(name, sizeof(name), inventory) != NULL) {
    name[strcspn(name, "\r\n")] = '\0';
    if (name[0] != '\0') {
      listed++;
      (void)resolve(name);
    }
  }
  fclose(inventory);
  if (listed == 0) {
    fail("inventory", "empty");
  }
  for (int index = 4; index < argc; index++) {
    if (dlsym(library, argv[index]) != NULL) {
      fail("resolvable internal symbol", argv[index]);
    }
  }
  if (failures != 0) {
    return;
  }
  /* Reports only a function the table calls and the inventory does not list. */
  FUNCTIONS(BIND)
}
#endif

/* Outputs and records a refusal may or may not touch. */
static uint64_t first, second;
static uint8_t destination[64], destination_copy[64];
static sirix_chunk_t chunk, chunk_copy;
static sirix_error_t error, error_copy;
static const uint8_t *unreadable;

static void arm(void) {
  first = CANARY;
  second = CANARY;
  memset(destination, FILL, sizeof(destination));
  memset(&chunk, FILL, sizeof(chunk));
  memset(&error, FILL, sizeof(error));
  memcpy(destination_copy, destination, sizeof(destination));
  memcpy(&chunk_copy, &chunk, sizeof(chunk));
  memcpy(&error_copy, &error, sizeof(error));
}

/* outputs: how many of first/second the call received and must have zeroed. */
static void refused(const char *name, sirix_status_t status, int outputs) {
  if (status != SIRIX_UNSUPPORTED) {
    fail(name, "status is not SIRIX_UNSUPPORTED");
  }
  if (outputs >= 1 && first != 0) {
    fail(name, "first output is not zero");
  }
  if (outputs >= 2 && second != 0) {
    fail(name, "second output is not zero");
  }
  if (outputs < 1 && first != CANARY) {
    fail(name, "wrote memory it was not given");
  }
  if (outputs < 2 && second != CANARY) {
    fail(name, "wrote memory it was not given");
  }
  if (memcmp(destination, destination_copy, sizeof(destination)) != 0) {
    fail(name, "wrote the destination buffer");
  }
  if (memcmp(&chunk, &chunk_copy, sizeof(chunk)) != 0) {
    fail(name, "wrote the chunk record");
  }
  if (memcmp(&error, &error_copy, sizeof(error)) != 0) {
    fail(name, "wrote the error record");
  }
}

/* CALL(outputs, function, arguments...): armed call, then the refusal contract. */
#define CALL(outputs, name, ...) \
  do { \
    arm(); \
    refused(#name, p_##name(__VA_ARGS__), outputs); \
  } while (0)
/* The same call with null outputs must still be a clean refusal. */
#define CALL_NULL(name, ...) \
  do { \
    arm(); \
    refused(#name " (null outputs)", p_##name(__VA_ARGS__), 0); \
  } while (0)

static void preview_contract(void) {
  const uint8_t *in = unreadable;
  const void *record = unreadable;
  const uint64_t len = 16;
  const sirix_handle_t h = 7;
  uint8_t *dst = destination;
  const uint64_t cap = sizeof(destination);

  if (p_sirix_abi_version() != PREVIEW_ABI_VERSION) {
    fail("sirix_abi_version", "a preview reports ABI 0.1");
  }
  if ((p_sirix_abi_version() >> 16) == SIRIX_ABI_MAJOR) {
    fail("sirix_abi_version", "a preview must not report the stable major");
  }
  if (p_sirix_capabilities() != 0) {
    fail("sirix_capabilities", "a preview reports no capability");
  }

  CALL(1, sirix_runtime_create, record, &first, &error);
  CALL_NULL(sirix_runtime_create, record, NULL, &error);
  CALL(1, sirix_thread_attach, h, &first, &error);
  CALL_NULL(sirix_thread_attach, h, NULL, &error);
  CALL(0, sirix_thread_detach, h, &error);
  CALL(0, sirix_runtime_destroy, h, h, &error);
  CALL(1, sirix_runtime_info, h, dst, cap, &first, &error);
  CALL_NULL(sirix_runtime_info, h, dst, cap, NULL, &error);

  CALL(1, sirix_database_create, h, in, len, record, &first, &error);
  CALL_NULL(sirix_database_create, h, in, len, record, NULL, &error);
  CALL(1, sirix_database_open, h, in, len, record, &first, &error);
  CALL_NULL(sirix_database_open, h, in, len, record, NULL, &error);
  CALL(1, sirix_resource_create, h, h, in, len, record, &first, &error);
  CALL_NULL(sirix_resource_create, h, h, in, len, record, NULL, &error);
  CALL(1, sirix_resource_open, h, h, in, len, &first, &error);
  CALL_NULL(sirix_resource_open, h, h, in, len, NULL, &error);
  CALL(1, sirix_resource_info, h, h, dst, cap, &first, &error);
  CALL_NULL(sirix_resource_info, h, h, dst, cap, NULL, &error);

  CALL(2, sirix_read_begin, h, h, record, &first, &second, &error);
  CALL_NULL(sirix_read_begin, h, h, record, NULL, NULL, &error);
  CALL(2, sirix_write_begin, h, h, &first, &second, &error);
  CALL_NULL(sirix_write_begin, h, h, NULL, NULL, &error);
  CALL(0, sirix_write_json, h, h, 0, SIRIX_ACTION_FIRST_CHILD, in, len, &error);
  CALL(0, sirix_write_xml, h, h, 0, SIRIX_ACTION_FIRST_CHILD, record, &error);
  CALL(1, sirix_commit, h, h, in, len, &first, &error);
  CALL_NULL(sirix_commit, h, h, in, len, NULL, &error);
  CALL(0, sirix_rollback, h, h, &error);
  CALL(1, sirix_read_json, h, h, 0, &first, &error);
  CALL_NULL(sirix_read_json, h, h, 0, NULL, &error);
  CALL(1, sirix_read_xml, h, h, 0, &first, &error);
  CALL_NULL(sirix_read_xml, h, h, 0, NULL, &error);
  CALL(2, sirix_bitemporal_open, h, h, record, record, &first, &second, &error);
  CALL_NULL(sirix_bitemporal_open, h, h, record, record, NULL, NULL, &error);

  CALL(1, sirix_query_prepare, h, h, in, len, record, &first, &error);
  CALL_NULL(sirix_query_prepare, h, h, in, len, record, NULL, &error);
  CALL(0, sirix_query_bind, h, h, in, len, in, len, record, &error);
  CALL(1, sirix_query_execute, h, h, &first, &error);
  CALL_NULL(sirix_query_execute, h, h, NULL, &error);
  CALL(1, sirix_diff_open, h, h, 1, 2, SIRIX_DIFF_INCLUDE_DATA, &first, &error);
  CALL_NULL(sirix_diff_open, h, h, 1, 2, SIRIX_DIFF_INCLUDE_DATA, NULL, &error);
  CALL(1, sirix_history_open, h, h, 1, 2, &first, &error);
  CALL_NULL(sirix_history_open, h, h, 1, 2, NULL, &error);

  CALL(0, sirix_cursor_read, h, h, dst, cap, &chunk, &error);
  CALL(1, sirix_cursor_item_info, h, h, dst, cap, &first, &error);
  CALL_NULL(sirix_cursor_item_info, h, h, dst, cap, NULL, &error);
  CALL(0, sirix_cursor_cancel, h, h, &error);
  CALL(0, sirix_handle_close, h, h, &error);
}

/* NATIVE-507: loading and calling a preview starts no thread and maps no JVM. */
static void process_state(void) {
  char line[4096];
  FILE *status = fopen("/proc/self/status", "r");
  int threads = -1;
  if (status != NULL) {
    while (fgets(line, sizeof(line), status) != NULL) {
      (void)sscanf(line, "Threads: %d", &threads);
    }
    fclose(status);
  }
  if (threads != 1) {
    fail("threads", "the process does not have exactly one thread");
  }
  FILE *maps = fopen("/proc/self/maps", "r");
  int mapped = 0;
  if (maps == NULL) {
    fail("maps", "cannot read /proc/self/maps");
    return;
  }
  while (fgets(line, sizeof(line), maps) != NULL) {
    if (strstr(line, "libjvm") != NULL) {
      fail("maps", "libjvm is mapped");
    }
    if (strstr(line, "libsirix") != NULL) {
      mapped = 1;
    }
  }
  fclose(maps);
  if (!mapped) {
    fail("maps", "libsirix is not mapped");
  }
}

int main(int argc, char **argv) {
  setvbuf(stdout, NULL, _IONBF, 0);
#ifdef SIRIX_CLIENT_LINKED
  const char *mode = "linked";
#else
  const char *mode = "dlopen";
#endif
  if (argc < 2 || strcmp(argv[1], mode) != 0 || getenv("JAVA_HOME") != NULL ||
      getenv("PATH") == NULL || strcmp(getenv("PATH"), "/nonexistent") != 0) {
    printf("FAIL usage: client %s in an empty environment with PATH=/nonexistent\n", mode);
    return 2;
  }
  void *page = mmap(NULL, 1 << 16, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  if (page == MAP_FAILED) {
    printf("FAIL setup: cannot map the unreadable page\n");
    return 2;
  }
  unreadable = (const uint8_t *)page + 4096;
  bind(argc, argv);
  if (failures == 0) {
    preview_contract();
    process_state();
  }
  if (failures != 0) {
    printf("client=%s fail (%d)\n", mode, failures);
    return 1;
  }
  printf("client=%s pass\n", mode);
  return 0;
}
