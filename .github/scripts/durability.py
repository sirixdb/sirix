"""Reject skipped or incomplete Gradle reports before publishing a release (TXN-302/303)."""
from pathlib import Path
import sys
from xml.etree import ElementTree as ET


# Lower bounds allow new scenarios. The derived harness currently covers five crash
# boundaries for each of the four versioning strategies.
MINIMUM_CASES = {
    'io.sirix.crash.PowerLossSimulationTest': 3,
    'io.sirix.crash.CrashRecoveryInjectionTest': 1,
    'io.sirix.index.aggregate.DerivedIndexCrashRecoveryTest': 20,
    'io.sirix.crash.XmlProjectionCrashRecoveryTest': 1,
}


def verify(directory):
    for name, minimum in MINIMUM_CASES.items():
        report = directory / f'TEST-{name}.xml'
        suite = ET.parse(report).getroot()
        cases = suite.findall('testcase')
        if len(cases) < minimum:
            raise ValueError(f'{name} ran {len(cases)} cases, expected at least {minimum}')
        for case in cases:
            for status in ('skipped', 'failure', 'error'):
                if case.find(status) is not None:
                    raise ValueError(f"{name} / {case.get('name')} ({status})")
        print(f"{name} ({len(cases)} passed in {suite.get('time')} seconds)")


if __name__ == '__main__':
    try:
        verify(Path(sys.argv[1]))
    except (OSError, ET.ParseError, ValueError) as error:
        sys.exit(f'Durability verification failed. {error}')
