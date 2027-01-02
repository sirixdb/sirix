"""A mutation analysis divided over jobs (spec/CONV-conventions.md, CONV-207).

The division is checked against the requirement as a plain model. The divided verdict is checked
against the undivided one: a stand-in for PIT writes, for a fixed set of mutants, the report and the
census that the changed-line map of its command asks for, so both ways see the same statuses.
"""
import contextlib
import json
import math
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from hypothesis import given, settings, strategies as st

from test_pr_mutation_dispositions import (METHODS, SOURCE, census_record, class_file, entry,
                                           mutant, mutation, run_alone)

settings.register_profile('parts', max_examples=60, deadline=None, derandomize=True)
settings.load_profile('parts')

CORE, QUERY, REST = 'sirix-core', 'sirix-query', 'sirix-rest-api'
OTHER = 'src/main/java/a/Other.java'


def selection(sizes):
    """`sizes`: {module: {source: number of changed lines}} as `select` records it."""
    return ({module: list(sources) for module, sources in sizes.items()},
            {module: {source: list(range(1, count + 1)) for source, count in sources.items()}
             for module, sources in sizes.items()})


def flat(part):
    return [(module, source, line) for module, sources in part.items()
            for source, lines in sources.items() for line in lines]


def EIGHT_FOR_A(module, source):
    return 8 if source == 'A' else 1


# @Verifies("CONV-207")
class DivisionTest(unittest.TestCase):
    """The requirement's rules 1 to 3 on the changes that decide them."""

    def divide(self, sizes):
        return mutation.divide(*selection(sizes))

    def test_a_change_of_at_most_400_lines_is_one_part(self):
        for sizes in ({CORE: {'A': 400}}, {CORE: {'A': 399}, QUERY: {'B': 1}}, {CORE: {'A': 1}}):
            with self.subTest(sizes=sizes):
                parts, size = self.divide(sizes)
                self.assertEqual((len(parts), size), (1, 400))

    def test_a_change_of_3000_lines_is_judged_in_parts_of_at_most_400(self):
        parts, size = self.divide({CORE: {'A': 2500, 'B': 500}})
        self.assertEqual((len(parts), size), (8, 400))
        self.assertEqual({len(flat(part)) for part in parts}, {375})

    def test_one_line_more_than_a_part_holds_makes_a_second_part(self):
        parts, _ = self.divide({CORE: {'A': 401}})
        self.assertEqual([len(flat(part)) for part in parts], [201, 200])

    def test_the_rest_module_has_parts_of_at_most_200(self):
        for count, sizes in ((1, [1]), (200, [200]), (201, [101, 100]), (675, [169, 169, 169, 168])):
            with self.subTest(count=count):
                parts, size = self.divide({REST: {'A': count}})
                self.assertEqual(([len(flat(part)) for part in parts], size), (sizes, 200))

    def test_a_job_that_holds_the_rest_module_uses_its_part_size(self):
        parts, size = self.divide({CORE: {'A': 400}, REST: {'B': 200}})
        self.assertEqual(([sorted(part) for part in parts], size), ([[CORE], [CORE], [REST]], 200))

    def test_a_large_module_is_dealt_out_and_small_modules_stay_whole_together(self):
        parts, _ = self.divide({CORE: {'A': 900}, QUERY: {'B': 150}, 'sirix-mcp': {'C': 200}})
        self.assertEqual([sorted(part) for part in parts],
                         [[CORE], [CORE], [CORE], ['sirix-mcp', QUERY]])

    def test_large_format_change_keeps_400_line_parts(self):
        parts, size = self.divide({CORE: {'A': 16631}, QUERY: {'B': 251}})
        self.assertEqual((len(parts), size), (43, 400))
        self.assertTrue(all(len(flat(part)) <= 400 for part in parts))

    def test_the_128th_part_is_the_last_and_the_parts_grow_instead(self):
        self.assertEqual([len(self.divide({CORE: {'A': count}})[0]) for count in (51200, 51201)],
                         [128, 128])
        parts, size = self.divide({CORE: {'A': 60001}})
        self.assertEqual((len(parts), size), (128, 469))

    def test_a_line_of_a_costly_source_counts_as_several(self):
        parts, size = mutation.divide(*selection({CORE: {'A': 100, 'B': 400}}), weight=EIGHT_FOR_A)
        self.assertEqual(([len(flat(part)) for part in parts], size), ([50, 50, 400], 400))

    def test_a_range_ends_inside_a_source_where_its_share_is_reached(self):
        parts, _ = mutation.divide(*selection({CORE: {'A': 3, 'B': 500}}), weight=EIGHT_FOR_A)
        self.assertEqual([{source: len(lines) for source, lines in part[CORE].items()}
                          for part in parts], [{'A': 3, 'B': 238}, {'B': 262}])

    def test_few_costly_lines_are_divided_like_many_usual_ones(self):
        self.assertEqual(len(self.divide({CORE: {'A': 51}})[0]), 1)
        parts, _ = mutation.divide(*selection({CORE: {'A': 51}}), weight=EIGHT_FOR_A)
        self.assertEqual([len(flat(part)) for part in parts], [26, 25])

    def test_small_modules_are_packed_by_what_their_lines_count_as(self):
        sizes = {CORE: {'A': 30}, QUERY: {'B': 200}}
        self.assertEqual(len(self.divide(sizes)[0]), 1)
        parts, _ = mutation.divide(*selection(sizes), weight=EIGHT_FOR_A)
        self.assertEqual([sorted(part) for part in parts], [[CORE], [QUERY]])

    def test_no_part_is_empty_however_much_a_line_counts_as(self):
        parts, _ = mutation.divide(*selection({CORE: {'A': 2}}), weight=lambda module, source: 1000)
        self.assertEqual([len(flat(part)) for part in parts], [1, 1])
        parts, _ = mutation.divide(*selection({CORE: {'A': 1, 'B': 1, 'C': 1}}), size=4,
                                   weight=lambda module, source: 9 if source == 'A' else 1)
        self.assertEqual([sorted(part[CORE]) for part in parts], [['A'], ['B'], ['C']])
        # The lines that count for most come last: each range before them still leaves them a range.
        parts, _ = mutation.divide(*selection({CORE: {'A': 2, 'B': 2}}), size=5,
                                   weight=lambda module, source: 9 if source == 'B' else 1)
        self.assertEqual([flat(part) for part in parts],
                         [[(CORE, 'A', 1)], [(CORE, 'A', 2)], [(CORE, 'B', 1)], [(CORE, 'B', 2)]])

    def test_the_ceiling_raises_the_size_by_what_the_lines_count_as(self):
        parts, size = mutation.divide(*selection({CORE: {'A': 2}}), size=1, limit=2,
                                      weight=lambda module, source: 9)
        self.assertEqual(([len(flat(part)) for part in parts], size), ([1, 1], 9))

    def test_the_costly_sources_of_the_core_get_parts_of_fifty_lines(self):
        body = 'src/main/java/io/sirix/index/hot/page/HOTLeafBody.java'
        parts, size = self.divide({CORE: {body: 1114}})
        self.assertEqual((len(parts), size, max(len(flat(part)) for part in parts)), (23, 400, 49))
        self.assertEqual(mutation.line_weight(CORE, body), 8)
        self.assertEqual(mutation.line_weight(CORE, 'src/main/java/io/sirix/settings/VersioningType.java'), 8)
        self.assertEqual(mutation.line_weight(CORE, 'src/main/java/io/sirix/index/hot/AbstractHOTIndexWriter.java'), 8)
        self.assertEqual(mutation.line_weight(CORE, 'src/main/java/io/sirix/page/pax/HeapBits.java'), 2)
        self.assertEqual(mutation.line_weight(QUERY, body), 1)
        self.assertEqual(mutation.line_weight(CORE, OTHER), 1)

    def test_every_source_that_counts_as_several_lines_is_a_source_of_its_module(self):
        root = Path(__file__).resolve().parents[3]
        for module, sources in mutation.SOURCE_LINE_WEIGHT.items():
            for source, weight in sources.items():
                with self.subTest(source=source):
                    self.assertTrue((root / 'bundles' / mutation.DIRECTORIES[module] / source).is_file())
                    self.assertGreater(weight, 1)

    def test_a_line_counts_as_a_whole_number_of_lines(self):
        for weight in (0, -1, 1.5, True):
            with self.subTest(weight=weight), self.assertRaises(ValueError):
                mutation.divide(*selection({CORE: {'A': 1}}), weight=lambda module, source: weight)

    def test_each_part_names_only_its_sources_and_assigns_zero_line_sources_once(self):
        parts, _ = mutation.divide(*selection({CORE: {'A': 1, 'B': 2, 'C': 0}}), size=1)
        self.assertEqual([sorted(part[CORE]) for part in parts], [['A', 'C'], ['B'], ['B']])

    def test_an_empty_selection_has_no_part(self):
        self.assertEqual(self.divide({}), ([], 400))

    def test_an_impossible_division_is_refused(self):
        for arguments in ({'size': 0}, {'limit': 0}):
            with self.subTest(arguments=arguments), self.assertRaises(ValueError):
                mutation.divide(*selection({CORE: {'A': 1}}), **arguments)


SIZES = st.dictionaries(st.sampled_from(sorted(mutation.DIRECTORIES)),
                        st.dictionaries(st.sampled_from('ABCDE'), st.integers(0, 60), min_size=1),
                        max_size=6)


# @Verifies("CONV-207")
class DivisionPropertyTest(unittest.TestCase):

    @given(SIZES, st.integers(1, 50), st.integers(1, 8))
    def test_the_parts_are_a_partition_within_the_stated_bounds(self, sizes, size, limit):
        selected, changed = selection(sizes)
        parts, used = mutation.divide(selected, changed, size, limit)
        lines = [line for part in parts for line in flat(part)]
        expected = flat(changed)
        self.assertEqual(sorted(lines), sorted(expected))
        self.assertEqual(len(lines), len(set(lines)))
        self.assertLessEqual(len(parts), limit)
        self.assertTrue(all(len(flat(part)) <= used for part in parts))
        self.assertGreaterEqual(used, size)
        self.assertEqual({module for part in parts for module in part}, set(selected))
        self.assertGreaterEqual(len(parts) * used, len(expected))
        for module, sources in changed.items():
            total = sum(map(len, sources.values()))
            shares = [sum(map(len, part[module].values())) for part in parts if module in part]
            self.assertEqual(len(shares), max(1, math.ceil(total / used)))
            self.assertLessEqual(max(shares) - min(shares), 1)
        if used > size:  # the smallest number of lines that fits the limit
            with patch.object(mutation, 'PART_LIMIT', limit):
                self.assertGreater(len(mutation.divide(selected, changed, used - 1, 10 ** 9)[0]),
                                   limit)

    @given(SIZES, st.dictionaries(st.sampled_from('ABCDE'), st.integers(1, 9)), st.integers(1, 50),
           st.integers(1, 8))
    def test_weighted_parts_are_a_partition_and_no_part_is_far_above_its_size(self, sizes, costs,
                                                                               size, limit):
        selected, changed = selection(sizes)

        def weight(module, source):
            return costs.get(source, 1)
        parts, used = mutation.divide(selected, changed, size, limit, weight)
        lines = [line for part in parts for line in flat(part)]
        self.assertEqual(sorted(lines), sorted(flat(changed)))
        self.assertEqual(len(lines), len(set(lines)))
        self.assertLessEqual(len(parts), limit)
        self.assertGreaterEqual(used, size)
        self.assertEqual({module for part in parts for module in part}, set(selected))
        heaviest = max(costs.values(), default=1)
        for part in parts:
            counted = sum(weight(module, source) for module, source, _ in flat(part))
            # A range may pass its share by less than its last line, or be one line alone.
            self.assertTrue(counted < used + heaviest or len(flat(part)) == 1, (counted, used))
        for module, sources in changed.items():
            total = sum(weight(module, source) * len(lines) for source, lines in sources.items())
            shares = [part[module] for part in parts if module in part]
            count = sum(map(len, sources.values()))
            self.assertEqual(len(shares), max(1, min(count, math.ceil(total / used))))
            self.assertTrue(all(any(share.values()) for share in shares) or count == 0)
        # None of these sources is in the table: without a weight the division is the plain one.
        self.assertEqual(mutation.divide(selected, changed, size, limit),
                         mutation.divide(selected, changed, size, limit, lambda module, source: 1))

    @given(SIZES, st.randoms(use_true_random=False))
    def test_the_division_depends_on_the_selection_alone(self, sizes, random):
        selected, changed = selection(sizes)

        def shuffled(mapping):
            keys = list(mapping)
            random.shuffle(keys)
            return {key: mapping[key] for key in keys}
        other = {module: random.sample(sources, len(sources))
                 for module, sources in shuffled(selected).items()}
        lines = {module: shuffled(sources) for module, sources in shuffled(changed).items()}
        self.assertEqual(mutation.divide(selected, changed, 7), mutation.divide(other, lines, 7))


REAL_TARGETS = mutation.resolve_targets
REAL_SCOPE = mutation.test_scope

class Checkout:
    """A git checkout with two changed core sources, and a stand-in for PIT over fixed mutants."""

    def __init__(self, root):
        self.root = root
        module = root / 'bundles/sirix-core'
        classes = module / 'build/classes/java/main/a'
        classes.mkdir(parents=True)
        for source, name in ((SOURCE, 'Foo'), (OTHER, 'Other')):
            (module / source).parent.mkdir(parents=True, exist_ok=True)
            (module / source).write_text(f'package a;\nclass {name} {{}}\n')
            (classes / f'{name}.class').write_bytes(class_file(f'a.{name}', f'{name}.java', METHODS))
        test = module / 'src/test/java/a/FooAllocationTest.java'
        test.parent.mkdir(parents=True)
        test.write_text('package a;\nclass FooAllocationTest {}\n')
        (root / '.github').mkdir()
        subprocess.run(['git', 'init', '-q', str(root)], check=True)
        self.commit()
        self.mutants, self.commands, self.failing_parts = [], [], ()
        self.target_files = []
        self.empty_log = '>> Generated 0 mutations Killed 0 (100%)\n'
        self.record_of = {}
        self.alone = lambda record: record
        self.evidence = root / 'evidence'

    def commit(self):
        subprocess.run(['git', '-C', str(self.root), '-c', 'user.name=t', '-c', 'user.email=t@t',
                        '-c', 'commit.gpgsign=false', 'commit', '-q', '--allow-empty', '-m', 'c'],
                       check=True)

    def pit(self, command, root, log, timeout):
        self.commands.append(command)
        target_path = Path(next(value.partition('=')[2] for value in command
                                 if value.startswith('-PprMutationTargetsFile=')))
        self.target_files.append(target_path.read_text().splitlines())
        path = Path(next(value.partition('=')[2] for value in command
                         if value.startswith('-PprMutationChangedLinesFile=')))
        kept = {(record.split('\t')[1], int(line)) for record in path.read_text().splitlines()[1:]
                for line in record.split('\t')[2].split()}
        reported, removed = [], []
        for status, line, name, index in self.mutants:
            if f'a.{name}' not in self.target_files[-1]:
                continue
            fields = {'klass': f'a.{name}', 'source': f'{name}.java', 'indexes': (index,)}
            if (f'{name}.java', line) in kept:
                if status is not None:  # PIT can filter an equivalent mutant after the restriction.
                    reported.append(mutant(status, line, **fields))
            else:
                removed.append(census_record(line, **fields))
        report = path.parent / 'report/mutations.xml'
        report.parent.mkdir(parents=True, exist_ok=True)
        report.write_text('<mutations>' + ''.join(reported) + '</mutations>')
        if self.empty_log and not reported:
            log.write_text(self.empty_log)
        (report.parent / mutation.UNINSTRUMENTED_FILE).write_text(''.join(
            text for name, text in self.record_of.items() if name in self.target_files[-1]))
        (path.parent / mutation.CENSUS_FILE).write_text(''.join(line + '\n' for line in removed))
        run_alone(path.parent, reported, self.alone)
        return int(len(self.commands) in self.failing_parts)

    def select(self, output, changed, head=None, base=None):
        output.mkdir(parents=True)
        dispositions = self.root / mutation.DISPOSITIONS_FILE
        dispositions.unlink(missing_ok=True)
        if head is not None:
            dispositions.write_text(head)
        (output / 'selection.json').write_text(json.dumps({
            'modules': {CORE: sorted(changed)}, 'changed_lines': {CORE: changed},
            'dispositions_base': base}))

    @contextlib.contextmanager
    def tools(self, size=2):
        divide = mutation.divide
        with patch.object(mutation, 'resolve_targets',
                          wraps=REAL_TARGETS) as self.targets, \
             patch.object(mutation, 'test_scope', return_value=(['a.FooTest*'], [], {})) as self.scope, \
             patch.object(mutation, 'execute', side_effect=self.pit), \
             patch.object(mutation, 'divide', side_effect=lambda selected, changed: divide(
                 selected, changed, size)):
            yield

    def whole(self, changed, **dispositions):
        output = self.root / 'whole/pr-mutation'
        self.select(output, changed, **dispositions)
        with self.tools():
            return self.outcome(mutation.run(self.root, output, 60, True), output)

    def analyse(self, changed, **dispositions):
        """Every part in an output directory of its own, uploaded and downloaded as CI does."""
        with self.tools():
            count = 1
            number = 0
            while number < count:
                number += 1
                output = self.root / f'job-{number}/pr-mutation'
                self.select(output, changed, **dispositions)
                count = len(mutation.divide(*mutation.read_selection(output)[:2])[0])
                mutation.run_part(self.root, output, 60, True, (number, count))
                shutil.copytree(output, self.evidence / f'pr-mutation-part-{number}')
        return count

    def judge(self, changed, job='judge', **dispositions):
        output = self.root / job / 'pr-mutation'
        self.select(output, changed, **dispositions)
        with self.tools():
            return self.outcome(mutation.judge(self.root, output, self.evidence, True), output)

    @staticmethod
    def outcome(code, output):
        return code, json.loads((output / 'results.json').read_text()), \
            (output / 'summary.md').read_text()


@contextlib.contextmanager
def checkout():
    with tempfile.TemporaryDirectory() as temp:
        yield Checkout(Path(temp))


CHANGED = {SOURCE: [10, 11, 12], OTHER: [20, 21]}
FOUR = [('KILLED', 10, 'Foo', 1), ('SURVIVED', 11, 'Foo', 7), ('KILLED', 12, 'Foo', 9),
        ('NO_COVERAGE', 21, 'Other', 3), ('SURVIVED', 11, 'Other', 5)]


def verdict(outcome):
    """What the requirement calls the verdict: the outcome, the counts and every judged mutant."""
    code, results, _ = outcome
    changed = [module['changed'] for module in results['modules'] if 'changed' in module]
    return {
        'code': code,
        **{name: sum(part[name] for part in changed)
           for name in ('total', 'killed', 'survived', 'no_coverage', 'detected')},
        **{name: sorted(json.dumps(value, sort_keys=True) for part in changed
                        for value in part[name])
           for name in ('failing', 'dispositioned_equivalent', 'dispositioned_out_of_lane')},
        'entries': [(record['class'], record['state'], record['failing'])
                    for record in results['dispositions']['entries']],
        'lines': sum(module['changed_line_count'] for module in results['modules'])}


# @Verifies("CONV-207")
class PartRunTest(unittest.TestCase):

    def test_a_part_analyses_its_lines_with_the_whole_test_scope_and_gives_no_verdict(self):
        with checkout() as work:
            work.mutants = FOUR
            self.assertEqual(work.analyse(CHANGED), 3)
            scopes = {tuple(value for value in command if value.startswith('-PprMutationTests='))
                      for command in work.commands}
            self.assertEqual((len(work.commands), len(scopes)), (3, 1))
            maps = [(work.root / f'job-{number}/pr-mutation/sirix-core' / mutation.CHANGED_LINES_FILE)
                    .read_text().splitlines()[1:] for number in (1, 2, 3)]
            self.assertEqual(maps, [['a\tFoo.java\t10 11'],
                                    ['a\tFoo.java\t12', 'a\tOther.java\t20'],
                                    ['a\tOther.java\t21']])
            results = json.loads((work.evidence / 'pr-mutation-part-2/results.json').read_text())
            self.assertIsNone(results['dispositions'])

    def test_a_part_selects_its_targets_and_the_undivided_test_scope(self):
        with checkout() as work, work.tools(), \
                patch.object(mutation, 'resolve_targets', wraps=REAL_TARGETS), \
                patch.object(mutation, 'test_scope', wraps=REAL_SCOPE):
            output = work.root / 'one/pr-mutation'
            work.select(output, CHANGED)
            test = work.root / 'bundles/sirix-core/src/test/java/a/RequirementTest.java'
            test.write_text('package a;\nclass RequirementTest {}\n')
            (test.parent / 'OtherTest.java').write_text('package a;\nclass OtherTest {}\n')
            (output / mutation.REQUIREMENT_TESTS_FILE).write_text('{"a.Foo": ["a.RequirementTest"]}')
            mutation.run(work.root, output, 60, True)
            for number in (1, 2, 3):
                mutation.run_part(work.root, output, 60, True, (number, 3))
            self.assertEqual(len(work.commands), 4)
            expected = [['a.Foo', 'a.Other'], ['a.Foo'], ['a.Foo', 'a.Other'], ['a.Other']]
            for command in work.commands:
                self.assertIn('-PprMutationTests=a.FooAllocationTest*,a.OtherTest*,a.RequirementTest*', command)
            self.assertEqual(work.target_files, expected)

    def test_part_targets_follow_source_attributes_including_nested_and_kotlin_classes(self):
        with checkout() as work, work.tools(size=1):
            module = work.root / 'bundles/sirix-core'
            kotlin_source = 'src/main/kotlin/a/Functions.kt'
            source = module / kotlin_source
            source.parent.mkdir(parents=True)
            source.write_text('package a\nfun function() = 1\n')
            java_classes = module / 'build/classes/java/main/a'
            kotlin_classes = module / 'build/classes/kotlin/main/a'
            kotlin_classes.mkdir(parents=True)
            (java_classes / 'Foo$Nested.class').write_bytes(
                class_file('a.Foo$Nested', 'Foo.java', METHODS))
            for name in ('FunctionsKt', 'FunctionsKt$1'):
                (kotlin_classes / f'{name}.class').write_bytes(
                    class_file(f'a.{name}', 'Functions.kt', METHODS))
            work.mutants = FOUR
            output = work.root / 'one/pr-mutation'
            work.select(output, {SOURCE: [10, 11], OTHER: [], kotlin_source: [2]})
            for number in (1, 2, 3):
                mutation.run_part(work.root, output, 60, True, (number, 3))
            self.assertEqual(work.target_files, [
                ['a.Foo', 'a.Foo$Nested', 'a.Other'], ['a.Foo', 'a.Foo$Nested'],
                ['a.FunctionsKt', 'a.FunctionsKt$1']])

    def two_modules(self, work):
        work.mutants = FOUR
        query = work.root / 'bundles/sirix-query'
        shutil.copytree(work.root / 'bundles/sirix-core', query)
        output = work.root / 'one/pr-mutation'
        work.select(output, {SOURCE: [10, 11]})
        manifest = json.loads((output / 'selection.json').read_text())
        manifest['modules'][QUERY] = [OTHER]
        manifest['changed_lines'][QUERY] = {OTHER: [20]}
        (output / 'selection.json').write_text(json.dumps(manifest))
        return output

    def test_a_part_analyses_its_own_modules_only(self):
        with checkout() as work, work.tools():
            output = self.two_modules(work)
            for number, module, sources in ((1, CORE, [SOURCE]), (2, QUERY, [OTHER])):
                self.assertEqual(mutation.run_part(work.root, output, 60, True, (number, 2)), 0)
                modules = json.loads((output / 'results.json').read_text())['modules']
                self.assertEqual([(entry['module'], entry['sources']) for entry in modules],
                                 [(module, sources)])

    def test_a_part_belongs_to_the_modules_of_its_job(self):
        with checkout() as work, work.tools():
            output = self.two_modules(work)
            self.assertEqual(mutation.run_part(work.root, output, 60, True, (1, 1), skip=[CORE]), 0)
            modules = json.loads((output / 'results.json').read_text())['modules']
            self.assertEqual([entry['module'] for entry in modules], [QUERY])

    def test_a_part_that_is_stopped_leaves_the_modules_it_finished(self):
        with checkout() as work, work.tools(size=3):
            output = self.two_modules(work)
            analysed = mutation.execute.side_effect

            def stopped(command, *rest):
                if work.commands:
                    raise KeyboardInterrupt
                return analysed(command, *rest)
            with patch.object(mutation, 'execute', side_effect=stopped), \
                    self.assertRaises(KeyboardInterrupt):
                mutation.run_part(work.root, output, 60, True, (1, 1))
            modules = json.loads((output / 'results.json').read_text())['modules']
            self.assertEqual([(entry['module'], entry['state']) for entry in modules],
                             [(CORE, 'complete')])

    def test_the_identity_of_a_part_changes_with_the_selected_lines_only(self):
        with checkout() as work:
            def identity(selected, changed):
                return mutation.part_identity(work.root, {CORE: selected}, {CORE: changed}, 1, 2)
            first = identity([SOURCE, OTHER], {SOURCE: [1], OTHER: [2]})
            self.assertEqual(identity([SOURCE, OTHER], {OTHER: [2], SOURCE: [1]}), first)
            self.assertNotEqual(identity([SOURCE, OTHER], {SOURCE: [1], OTHER: [3]}), first)
            self.assertNotEqual(identity([SOURCE], {SOURCE: [1], OTHER: [2]}), first)

    def test_a_part_of_another_division_is_refused(self):
        with checkout() as work, work.tools():
            output = work.root / 'one/pr-mutation'
            work.select(output, CHANGED)
            with self.assertRaisesRegex(ValueError, 'has 3 part'):
                mutation.run_part(work.root, output, 60, True, (1, 4))

    def test_an_unfinished_part_fails_its_job(self):
        with checkout() as work, work.tools():
            work.mutants, work.failing_parts = FOUR, (1,)
            output = work.root / 'one/pr-mutation'
            work.select(output, CHANGED)
            self.assertEqual(mutation.run_part(work.root, output, 60, True, (1, 3)), 1)
            self.assertEqual(mutation.run_part(work.root, output, 60, True, (1, 3)), 0)

    def test_the_command_line_names_a_part(self):
        self.assertEqual(mutation.parse_part('3/10'), (3, 10))
        self.assertEqual(mutation.parse_part('10/10'), (10, 10))
        for text in ('0/3', '4/3', '3', '1/0', '-1/2', '1/2/3', ' 1/2'):
            with self.subTest(text=text), self.assertRaises(mutation.argparse.ArgumentTypeError):
                mutation.parse_part(text)

    def test_the_matrix_lists_the_parts_of_the_divided_jobs_only(self):
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp)

            def listed(sizes):
                modules, changed = selection(sizes)
                (output / 'selection.json').write_text(json.dumps(
                    {'modules': modules, 'changed_lines': changed}))
                return mutation.list_parts(output)
            self.assertEqual(listed({CORE: {'A': 400}, REST: {'B': 200}}), [])
            self.assertEqual(listed({}), [])
            self.assertEqual(listed({CORE: {'A': 400}, REST: {'B': 201}}), [
                {'lane': 'pr-mutation-rest', 'part': '1/2', 'artifact': 'pr-mutation-rest-part-1'},
                {'lane': 'pr-mutation-rest', 'part': '2/2', 'artifact': 'pr-mutation-rest-part-2'}])
            self.assertEqual([(entry['lane'], entry['part']) for entry in
                              listed({CORE: {'A': 500}, QUERY: {'A': 100}, REST: {'B': 1}})],
                             [('pr-mutation', '1/3'), ('pr-mutation', '2/3'), ('pr-mutation', '3/3')])


STATUSES = st.sampled_from(('KILLED', 'SURVIVED', 'NO_COVERAGE', 'TIMED_OUT'))
MUTANTS = st.lists(st.tuples(STATUSES, st.sampled_from((10, 11, 12, 20, 21)),
                             st.sampled_from(('Foo', 'Other')), st.integers(1, 9)),
                   min_size=1, max_size=12, unique_by=lambda value: value[2:])


# @Verifies("CONV-207")
class JudgePartsTest(unittest.TestCase):

    def both(self, work, changed=None, **dispositions):
        changed = changed or CHANGED
        whole = work.whole(changed, **dispositions)
        work.analyse(changed, **dispositions)
        return whole, work.judge(changed, **dispositions)

    def test_each_scope_field_must_match_the_judges_selection(self):
        for field, wrong in {'targets': ['a.Wrong'], 'tests': ['a.WrongTest*'],
                             'unmapped': ['Other.java'], 'resolution': {'bad': 'named'},
                             'restricted': False, 'excluded_tags': [], 'services': ['wrong'],
                             'mutants_per_class': 1}.items():
            with self.subTest(field=field), checkout() as work:
                work.analyse(CHANGED)
                report = work.evidence / 'pr-mutation-part-2/results.json'
                document = json.loads(report.read_text())
                document['modules'][0][field] = wrong
                report.write_text(json.dumps(document))
                code, _, summary = work.judge(CHANGED)
                self.assertEqual(code, 1)
                self.assertIn('scope disagrees', summary)

    def test_the_divided_verdict_is_the_undivided_one(self):
        accepted = entry(indexes=[7])
        stale = entry(**{'class': 'a.Other'}, indexes=[99])
        elsewhere = entry(**{'class': 'a.Other'}, indexes=[5])
        cases = {'undisposed': {}, 'accepted': {'head': accepted},
                 'stale': {'head': stale, 'base': stale},
                 'off the diff': {'head': elsewhere, 'base': elsewhere},
                 'to confirm': {'head': accepted, 'base': accepted}, 'invalid': {'head': '[[x]]'}}
        for name, dispositions in cases.items():
            with self.subTest(case=name), checkout() as work:
                work.mutants = FOUR
                whole, divided = self.both(work, **dispositions)
                self.assertEqual(verdict(divided), verdict(whole))
                self.assertEqual(verdict(whole)['code'], 1)

    def test_a_clean_change_stays_clean_and_the_summary_says_how_it_was_divided(self):
        with checkout() as work:
            work.mutants = [('KILLED', 10, 'Foo', 1), ('SURVIVED', 11, 'Foo', 7),
                            ('KILLED', 12, 'Foo', 8), ('KILLED', 21, 'Other', 9)]
            whole, divided = self.both(work, head=entry())
            self.assertEqual(verdict(divided), verdict(whole))
            self.assertEqual(divided[0], 0)
            self.assertEqual(divided[1]['division'], {'parts': 3, 'lines': 2})
            self.assertIn('divided into 3 parts of at most 2 changed lines', divided[2])
            self.assertIn('sirix-core (part 2 of 3): complete', divided[2])
            self.assertNotIn('division', whole[1])

    def test_the_divided_result_lists_what_nobody_analysed_as_the_undivided_one(self):
        def judged(work, name, judge):
            output = work.root / name / 'pr-mutation'
            work.select(output, CHANGED)
            manifest = json.loads((output / 'selection.json').read_text())
            manifest['modules'][CORE].remove(OTHER)  # a comment-only source
            manifest['not_built'] = ['bundles/sirix-core/src/main/java/a/Left.java']
            (output / 'selection.json').write_text(json.dumps(manifest))
            judge(output)
            document = json.loads((output / 'results.json').read_text())
            return {key: value for key, value in document.items()
                    if key not in ('modules', 'division')}
        with checkout() as work, work.tools():
            whole = judged(work, 'whole', lambda output: mutation.run(
                work.root, output, 60, True, skip=[REST]))
            divided = judged(work, 'judge', lambda output: mutation.judge(
                work.root, output, work.evidence, True, skip=[REST]))
            self.assertEqual(divided, whole)
            self.assertEqual(whole['comment_only'], {CORE: {OTHER: 2}})
            self.assertTrue(whole['not_built'] and whole['partition'])

    @settings(max_examples=25)
    @given(MUTANTS, st.booleans())
    def test_any_statuses_are_judged_as_undivided(self, mutants, disposed):
        with checkout() as work:
            # Exercise arbitrary statuses with independently complete evidence for every part.
            work.mutants = mutants + [('KILLED', 10, 'Foo', 101), ('KILLED', 12, 'Foo', 102),
                                      ('KILLED', 21, 'Other', 103)]
            whole, divided = self.both(work, head=entry() if disposed else None)
            self.assertEqual(verdict(divided), verdict(whole))

    def spoiled(self, spoil):
        with checkout() as work:
            work.mutants = [('KILLED', line, 'Foo', line) for line in (10, 11, 12)]
            work.mutants.append(('KILLED', 21, 'Other', 21))
            work.analyse(CHANGED)
            spoil(work)
            return work.judge(CHANGED)

    def test_the_untouched_evidence_of_these_cases_is_clean(self):
        self.assertEqual(self.spoiled(lambda work: None)[0], 0)

    def test_a_part_without_its_own_evidence_is_never_clean(self):
        second = 'pr-mutation-part-2'

        def edit(name, change):
            def spoil(work):
                path = work.evidence / second / name
                document = json.loads(path.read_text())
                change(document)
                path.write_text(json.dumps(document))
            return spoil

        def replace_by_the_first(work):
            shutil.rmtree(work.evidence / second)
            shutil.copytree(work.evidence / 'pr-mutation-part-1', work.evidence / second)
        module = 'sirix-core/report/mutations.xml'
        cases = {
            'missing': lambda work: shutil.rmtree(work.evidence / second),
            'no part': lambda work: shutil.rmtree(work.evidence),
            'twice': replace_by_the_first,
            'another revision': lambda work: work.commit(),
            'another selection': edit('part.json', lambda part: part.update(selection='0' * 64)),
            'another division': edit('part.json', lambda part: part.update(of=4)),
            'no identity': lambda work: (work.evidence / second / 'part.json').unlink(),
            'no result': lambda work: (work.evidence / second / 'results.json').unlink(),
            'not an object': lambda work: (work.evidence / second / 'results.json').write_text('[]'),
            'another module': edit('results.json',
                                   lambda value: value['modules'][0].update(module=QUERY)),
            'unfinished': edit('results.json', lambda value: value['modules'][0].update(
                executed=False, state='timed out', error='too slow')),
            'unclear': edit('results.json', lambda value: value['modules'][0].update(executed=None)),
            'contradicting': edit('results.json',
                                  lambda value: value['modules'][0].update(executed=False)),
            'torn report': lambda work: (work.evidence / second / module).write_text('<mutations><m'),
            'torn census': lambda work: (work.evidence / second / 'sirix-core' / mutation.CENSUS_FILE)
            .write_text('{'),
        }
        reasons = {'missing': 'it left no evidence', 'twice': 'its evidence was made for',
                   'another revision': 'its evidence was made for',
                   'another module': 'it does not report exactly its modules',
                   'not an object': 'the evidence of the part is unusable: '}
        for name, spoil in cases.items():
            with self.subTest(case=name):
                code, results, summary = self.spoiled(spoil)
                if name in reasons:
                    part = results['modules'][1]
                    self.assertEqual((part['state'], part['sources']), ('error', sorted(CHANGED)))
                    self.assertIn(reasons[name], part['error'])
                self.assertEqual(code, 1)
                states = {module['part']: module['state'] for module in results['modules']}
                self.assertEqual(set(states), {'1 of 3', '2 of 3', '3 of 3'})
                self.assertNotEqual(states['2 of 3'], 'complete')
                self.assertIn('sirix-core (part 2 of 3)', summary)

    def test_evidence_of_no_part_is_refused(self):
        def add(work):
            shutil.copytree(work.evidence / 'pr-mutation-part-1', work.evidence / 'pr-mutation-part-4')
        with self.assertRaisesRegex(ValueError, 'pr-mutation-part-4'):
            self.spoiled(add)

    def test_a_changed_line_mutant_that_every_part_removed_fails(self):
        # A census explains an empty report of one part; the other parts' censuses refute it.
        report = 'pr-mutation-part-2/sirix-core/report/mutations.xml'
        for lose in (lambda work: (work.evidence / report).write_text('<mutations></mutations>'),
                     lambda work: (work.evidence / report).unlink()):
            code, results, summary = self.spoiled(lose)
            self.assertEqual(results['modules'][1]['state'], 'error')
            self.assertEqual(code, 1)
            self.assertIn('sirix-core (part 2 of 3)', summary)
            self.assertIn('report count differs from the completed part', summary)

    def test_a_part_with_a_truncated_but_valid_report_is_incomplete(self):
        def lose_one_mutant(work):
            report = work.evidence / 'pr-mutation-part-1/sirix-core/report/mutations.xml'
            report.write_text('<mutations>' + mutant('KILLED', 10, indexes=(10,)) + '</mutations>')

        code, results, summary = self.spoiled(lose_one_mutant)
        self.assertEqual(code, 1)
        self.assertEqual(results['modules'][0]['state'], 'error')
        self.assertIn('report count differs from the completed part', summary)

    def test_a_part_with_only_filtered_equivalents_is_a_completed_measurement(self):
        with checkout() as work:
            work.mutants = [('KILLED', 10, 'Foo', 1), ('KILLED', 11, 'Foo', 2),
                            (None, 12, 'Foo', 3), ('KILLED', 21, 'Other', 4)]
            whole, divided = self.both(work)
            self.assertEqual(verdict(divided), verdict(whole))
            self.assertEqual(divided[0], 0)

    def test_a_zero_mutant_part_needs_positive_completion_evidence(self):
        prescan = ('12:00 PIT >> INFO : Created 0 mutation test units in pre scan\n'
                   '12:00 PIT >> INFO : Skipping coverage and analysis as no mutations found\n')
        statistic = '>> Generated 0 mutations Killed 0 (100%)\n'
        cases = [(statistic, True), (prescan, True), ('', False),
                 (prescan.splitlines()[0] + '\n', False),
                 (statistic + '>> Generated 3 mutations Killed 3 (100%)\n', False)]
        for log, proven in cases:
            with self.subTest(log=log), checkout() as work:
                work.empty_log = log
                work.mutants = [('KILLED', 10, 'Foo', 1), ('KILLED', 12, 'Foo', 2)]
                work.analyse({SOURCE: [10, 11], OTHER: [20, 21]})
                code, results, _ = work.judge({SOURCE: [10, 11], OTHER: [20, 21]})
                self.assertEqual(code, int(not proven))
                self.assertEqual(results['modules'][1]['state'], 'complete' if proven else 'error')

    def test_the_judge_requires_the_completed_empty_parts_log(self):
        with checkout() as work:
            work.mutants = [('KILLED', 10, 'Foo', 1), (None, 12, 'Foo', 2),
                            ('KILLED', 21, 'Other', 3)]
            work.analyse(CHANGED)
            log = work.evidence / 'pr-mutation-part-2/sirix-core/pitest.log'
            log.unlink()
            code, _, summary = work.judge(CHANGED)
            self.assertEqual(code, 1)
            self.assertIn('part 2 of 3 reported nothing for its lines', summary)

    def test_a_mutant_filtered_by_pit_after_line_selection_is_clean(self):
        with checkout() as work:
            work.mutants = [('KILLED', 10, 'Foo', 1), (None, 11, 'Foo', 2), ('KILLED', 12, 'Foo', 3),
                            ('KILLED', 21, 'Other', 4)]
            whole, divided = self.both(work)
            self.assertEqual(whole[0], 0)
            self.assertEqual(verdict(divided), verdict(whole))

    def test_a_changed_line_missing_from_every_parts_map_fails(self):
        divide = mutation.divide

        def omit_line(selected, changed, size):
            parts, bound = divide(selected, changed, size)
            parts[1][CORE][SOURCE].remove(12)
            return parts, bound

        with patch.object(mutation, 'divide', omit_line), \
                self.assertRaisesRegex(ValueError, 'assign every changed line exactly once'):
            self.spoiled(lambda work: None)

    def test_the_owning_part_alone_cannot_remove_a_mutant_on_its_line(self):
        def remove(work):
            directory = work.evidence / 'pr-mutation-part-2/sirix-core'
            with (directory / mutation.CENSUS_FILE).open('a') as census:
                census.write(census_record(12, indexes=(99,)) + '\n')

        code, _, summary = self.spoiled(remove)
        self.assertEqual(code, 1)
        self.assertIn('a.Foo:12', summary)
        self.assertNotIn('no part measured it', summary)

    def test_a_generated_mutant_accounts_for_an_empty_report(self):
        owner = {'_mutants': [], '_generated': {'generated': {}}, 'part': '1 of 2',
                 '_part_lines': {('a', 'Foo.java'): {10}}}
        other = {'_census': {('a.Foo',): {'source': 'Foo.java', 'line': 10}}}
        self.assertIsNone(mutation.empty_part_violation(owner, [owner, other]))

    def test_only_a_changed_line_mutant_that_nobody_judged_is_named_and_once(self):
        source = 'src/main/kotlin/a/b/Foo.kt'

        def census(line, index, name='Foo'):
            record = json.loads(census_record(line, klass=f'a.b.{name}', source=f'{name}.kt',
                                              indexes=(index,)))
            return mutation.census_identity(record), {'line': line, 'source': f'{name}.kt'}
        reported, generated, lost = census(10, 1), census(11, 2), census(12, 3)
        off_the_diff = dict([census(99, 4), census(10, 5, 'Neighbour')])
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'bundles/sirix-core' / source
            path.parent.mkdir(parents=True)
            path.write_text('package a.b\nclass Foo\n')
            # The first part reported one mutant and removed a compiler-generated one (CONV-205);
            # each part's census holds the mutants of the other part's lines.
            parts = [{'module': CORE, 'sources': [source], 'state': 'complete',
                      'targets': ['a.b.Foo', 'a.b.Neighbour'], '_mutants': [{'identity': reported[0]}], '_generated': dict([generated]),
                      '_census': {**off_the_diff, **dict([lost])}},
                     {'module': CORE, 'sources': [source], 'state': 'complete', 'targets': ['a.b.Foo', 'a.b.Neighbour'], '_mutants': [],
                      '_part_lines': {('a.b', 'Foo.kt'): set()},
                      '_generated': {}, '_census': {**off_the_diff, **dict([reported, generated, lost])}}]
            changed = {CORE: {source: [10, 11, 12]}}
            found = list(mutation.unmeasured_mutants(Path(temp), parts, changed))
            self.assertEqual([result is parts[0] for result, _ in found], [True])
            self.assertTrue(found[0][1].startswith(f'a.b.Foo:12 ({lost[0][3]}) '), found[0][1])
            # A different module can measure the same identity without covering this one.
            query = Path(temp) / 'bundles/sirix-query' / source
            query.parent.mkdir(parents=True)
            query.write_text(path.read_text())
            parts.append({'module': QUERY, 'sources': [source], 'state': 'complete',
                          'targets': ['a.b.Foo'], '_mutants': [{'identity': lost[0]}], '_generated': {}, '_census': {}})
            changed[QUERY] = {source: [12]}
            self.assertEqual(list(mutation.unmeasured_mutants(Path(temp), parts, changed)), found)
            parts[1]['state'] = 'timed out'
            self.assertEqual(list(mutation.unmeasured_mutants(Path(temp), parts, changed)), [])

    def test_a_job_without_a_changed_source_judges_its_entries_only(self):
        with checkout() as work, work.tools():
            output = work.root / 'judge/pr-mutation-rest'
            work.select(output, CHANGED, head=entry())
            code = mutation.judge(work.root, output, work.evidence, True, only=[REST])
            results = json.loads((output / 'results.json').read_text())
            self.assertEqual((code, results['modules']), (0, []))
            self.assertEqual(results['dispositions']['elsewhere'], 1)


if __name__ == '__main__':
    unittest.main()
