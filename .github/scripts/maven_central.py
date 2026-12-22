"""Release or drop a deployment that waits, validated, on the Central Portal (OPS-105).

  maven_central.py deployment-id LOG     print the id of the deployment a Gradle publish log names
  maven_central.py await-validated ID    wait until the portal has validated the deployment
  maven_central.py release ID            make a validated deployment public
  maven_central.py drop ID               discard a deployment that is not public

Gradle uploads the jars. The release then tests them from the portal's per-deployment repository
and calls `release` only if they passed. The token is read from MAVEN_CENTRAL_TOKEN: the base64 of
`username:password`, https://central.sonatype.org/publish/publish-portal-api/.
"""
import json
import os
from pathlib import Path
import re
import sys
import time
import urllib.error
import urllib.request


API = 'https://central.sonatype.com/api/v1/publisher'
UUID = re.compile(r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}')
UPLOADED = re.compile(r'Uploaded bundle to Central Portal as .*, deployment id: (\S+)')
WAITING = {'PENDING', 'VALIDATING'}


class PortalError(Exception):
    """The portal refused a call, or a deployment is not in the state the release needs."""


def require_id(value):
    if not UUID.fullmatch(value):
        raise PortalError(f'Not a deployment id: {value!r}')
    return value


def deployment_id(log):
    """The one deployment the log reports; a release that uploaded none or several is refused."""
    ids = set(UPLOADED.findall(log))
    if len(ids) != 1:
        raise PortalError(f'Expected one uploaded deployment in the log, found {len(ids)}')
    return require_id(ids.pop())


class Portal:
    def __init__(self, token, api=API, sleep=time.sleep):
        if not token:
            raise PortalError('MAVEN_CENTRAL_TOKEN is not set')
        self.token = token
        self.api = api
        self.sleep = sleep

    def call(self, method, path):
        request = urllib.request.Request(f'{self.api}/{path}', method=method,
                                         headers={'Authorization': f'Bearer {self.token}'})
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                return response.read().decode()
        except urllib.error.HTTPError as error:
            raise PortalError(f'{method} {path}: HTTP {error.code} {error.read().decode(errors="replace")}') from error
        except OSError as error:
            raise PortalError(f'{method} {path}: {error}') from error

    def status(self, deployment):
        return json.loads(self.call('POST', f'status?id={deployment}'))

    def await_validated(self, deployment, attempts=90, interval=20):
        for attempt in range(attempts):
            if attempt:
                self.sleep(interval)
            status = self.status(deployment)
            state = status.get('deploymentState')
            if state == 'VALIDATED':
                return
            if state not in WAITING:
                raise PortalError(f'Deployment {deployment} is {state}: {json.dumps(status.get("errors"))}')
        raise PortalError(f'Deployment {deployment} is still {state} after {attempts} checks')

    def release(self, deployment):
        """Publish what was tested. A deployment that is public already is left alone, so that a
        promotion that failed later can be rerun; every other state is refused, not waited for."""
        state = self.status(deployment).get('deploymentState')
        if state in ('PUBLISHING', 'PUBLISHED'):
            return
        if state != 'VALIDATED':
            raise PortalError(f'Deployment {deployment} is {state}, not VALIDATED')
        self.call('POST', f'deployment/{deployment}')

    def drop(self, deployment):
        state = self.status(deployment).get('deploymentState')
        if state not in ('VALIDATED', 'FAILED'):
            raise PortalError(f'Deployment {deployment} is {state} and cannot be dropped')
        self.call('DELETE', f'deployment/{deployment}')


def main(arguments, environment, api=API):
    if len(arguments) != 2 or arguments[0] not in ('deployment-id', 'await-validated', 'release', 'drop'):
        print(__doc__, file=sys.stderr)
        return 2
    command, value = arguments
    try:
        if command == 'deployment-id':
            print(deployment_id(Path(value).read_text()))
            return 0
        portal = Portal(environment.get('MAVEN_CENTRAL_TOKEN'), api)
        action = {'await-validated': portal.await_validated, 'release': portal.release, 'drop': portal.drop}[command]
        action(require_id(value))
        print(f'{command}: {value}')
        return 0
    except (PortalError, OSError, ValueError) as error:
        print(f'Maven Central: {error}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:], os.environ))
