# Bug: The libsirix host-path check read only one of the forms a recorded path can take

- Fix / issue: libsirix shared build ([#1438](https://github.com/sirixdb/sirix/issues/1438)),
  [NATIVE-505](../../spec/NATIVE-embedded-c-api.md#native-505--self-contained-binary). Found in
  review of the new checker before merge; nothing merged or released was affected.
- Symptom: `check_host_paths` searched the published bytes for each location as UTF-8 only, in the
  file's own bytes only, reported at most one occurrence per location, and searched a location only
  in the form it was given. A binary that records a builder location as a UTF-16 string, or inside
  the gzip member that carries the software bill of materials, was reported as `PASS NATIVE-505`
  and summarised as a clean artifact — the failure class the host-path postmortem of this same
  change exists to prevent. The repository's check of the same invariant on the sibling artifact,
  `tests/native/check_executable.py`, already searched UTF-8, UTF-16-LE and every gzip member.
  The measured build is clean: `libsirix.so.0` (77,727,928 bytes) holds one decodable gzip member,
  the CycloneDX bill of materials (17,897 bytes decompressed), and neither the raw bytes nor that
  member carry a host location in either encoding. This was a gap in the check, not a path in the
  product.
- Trigger: a host location that reaches the image as a UTF-16 string or as a line of the embedded
  bill of materials; a second occurrence of a location already found once; a repository, Gradle
  user home or GraalVM home reached through a symbolic link and recorded in its resolved form.
- Root cause: the library checker wrote a second scan for a requirement the repository already had
  a scan for. Written against the only shape its fixtures produced, it encoded "a location occurs
  in the bytes" as "the UTF-8 bytes of the prefix appear once in the uncompressed file" — three
  assumptions about the artifact that NATIVE-505 never made, and that the sibling check had already
  been taught not to make.
- Why tests missed it: every host-path test planted an ASCII path in the raw bytes of a file, the
  one shape the scan was written for. No test planted a location the way an image actually carries
  one — compressed, as UTF-16, more than once, or behind a symbolic link — so no assumption of the
  scan was ever contradicted.
- Regression test: `HostPathTest` in `tests/native/test_check_library.py`:
  `test_a_host_path_inside_an_embedded_gzip_member_is_reported`,
  `test_a_host_path_written_as_utf16_is_reported`,
  `test_every_occurrence_of_one_host_path_is_reported`,
  `test_a_location_reached_through_a_symbolic_link_is_found_by_its_resolved_form`,
  `test_a_clean_file_with_a_gzip_member_and_stray_magic_passes` and
  `test_a_longer_name_that_begins_with_a_host_path_is_no_match`. The first four fail before the fix
  (the scan reports nothing, or only the first occurrence) and pass after. Command:
  `python3 -m unittest discover -s tests/native -p 'test_*.py'`.
- Lesson: [A second check of one invariant must reuse the first one's
  scan](../LESSONS.md#lessons-from-failures).
  Plant the evidence the way the artifact really carries it, not the way the fixture does.
