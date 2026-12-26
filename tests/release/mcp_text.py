"""Print the text of an MCP tool result read from stdin; fail if the tool or the call failed."""
import json
import sys


def main():
    response = json.load(sys.stdin)
    if 'error' in response:
        sys.exit(f"JSON-RPC error: {json.dumps(response['error'])}")
    result = response['result']
    texts = [item['text'] for item in result['content'] if item['type'] == 'text']
    if result.get('isError') or len(texts) != 1:
        sys.exit(f'Tool failed: {json.dumps(result)}')
    try:
        # Member order inside a structured result is not specified; everything else is compared.
        sys.stdout.write(json.dumps(json.loads(texts[0]), sort_keys=True, separators=(',', ':')))
    except ValueError:
        sys.stdout.write(texts[0])


if __name__ == '__main__':
    main()
