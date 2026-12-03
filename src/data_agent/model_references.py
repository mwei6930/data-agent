"""Model-only aliases for application reference metadata; DLP stays on the actual payload."""

import re

REFERENCE = re.compile(r"(query|snap|investigation|semantic_model|policy|ruleset|profile_revision)_[0-9a-f]{20}")
KEYS = frozenset({'query_id', 'last_query_id', 'snapshot_id', 'investigation_id',
                  'last_investigation_id', 'catalog_version', 'revision', 'profile_revision'})
# These are business content, never application reference metadata, including nested JSON rows.
CONTENT = frozenset({'rows', 'sql', 'normalized_sql', 'question', 'answer', 'description',
                     'title', 'label', 'error', 'message', 'examples', 'corrections', 'preferences'})
HEX_LETTERS = str.maketrans('0123456789abcdef', 'abcdefghijklmnop')


def source_footer(result):
    """Same canonical suffix for display and for recognizing app-added history provenance."""
    footer = ''
    evidence = [e['output'] for e in result.get('trace', [])
                if e.get('kind') == 'tool' and e.get('name') == 'query_data' and e.get('success')]
    if result.get('status') == 'completed' and evidence:
        footer += '\n\n查询来源：\n' + '\n'.join(
            f"- {e['query_id']} · {e['snapshot_id']} · {e.get('metric_version', '未指定指标版本')}" for e in evidence)
    if result.get('status') == 'answered_without_query' and result.get('historical_evidence'):
        footer += '\n\n历史查询来源：\n' + '\n'.join(
            f"- {e['query_id']} · {e['snapshot_id']} · {e['metric_version']}"
            for e in result['historical_evidence']
        )
    if result.get('investigation_ids'):
        records = [e['output'] for e in result.get('trace', [])
                   if e.get('kind') == 'tool' and e.get('name') == 'investigate_change'
                   and e.get('output', {}).get('investigation_id')]
        footer += '\n\n调查来源：\n' + '\n'.join(f"- {r['investigation_id']} · {r['snapshot_id']}" for r in records)
    return footer


class ModelReferences:
    def __init__(self):
        self.aliases = {}

    def reference(self, value):
        if not isinstance(value, str) or not REFERENCE.fullmatch(value):
            return value
        prefix, tail = value.rsplit('_', 1)
        alias = 'ref_' + prefix + '_' + tail.translate(HEX_LETTERS)
        self.aliases[alias] = value
        return alias

    def project(self, value):
        if isinstance(value, list):
            return [self.project(v) for v in value]
        if not isinstance(value, dict):
            return value
        result = {}
        for key, item in value.items():
            if key in CONTENT:
                result[key] = item
            elif key in KEYS:
                result[key] = self.reference(item)
            elif key in {'query_ids', 'snapshot_ids', 'investigation_ids'} and isinstance(item, list):
                result[key] = [self.reference(v) for v in item]
            elif key == 'sources' and isinstance(item, dict):
                result[key] = {k:self.reference(v) for k,v in item.items()}
            else:
                result[key] = self.project(item)
        return result

    def restore_arguments(self, arguments):
        # Decode only references registered by this Agent, in actual tool reference parameters.
        return {key:self.aliases.get(value, value) if key in KEYS and isinstance(value,str) else value
                for key,value in arguments.items()}

    def tool_output(self, name, output):
        projected = self.project(output)
        if name == 'get_lineage':
            # Graph node/edge IDs embed query/snapshot references; labels and SQL stay intact.
            def graph_id(value):
                if not isinstance(value, str):
                    return value
                for alias, original in self.aliases.items():
                    value = value.replace(original, alias)
                return value
            projected['nodes'] = [{**n, 'id':graph_id(n['id'])} for n in projected.get('nodes', [])]
            projected['edges'] = [{**e, **{k:graph_id(e[k]) for k in ('source','target') if k in e}}
                                  for e in projected.get('edges', [])]
        return projected

    def history_message(self, message):
        content = message['content']
        result = message.get('_application_result') if message['role'] == 'assistant' else None
        if isinstance(result, dict) and content == result.get('answer'):
            footer = source_footer(result)
            if footer and content.endswith(footer):
                projected = source_footer(self.project(result))
                content = content[:-len(footer)] + projected
        # Drop the in-process provenance tag before constructing the real model request.
        return {'role':message['role'], 'content':content}
