export const rules = [
  {
    id: 'deepseek_assistant_tool_order',
    title: 'Group tool calls with their results',
    description:
      'Move plain assistant text before a complete set of calls. Keep the text and the original result order.',
    protocols: ['Responses'],
    before: 'call a · call b · assistant · output b · output a',
    after: 'assistant · call a · call b · output b · output a',
  },
  {
    id: 'deepseek_chat_tool_order',
    title: 'Restore the next tool result',
    description:
      'Move a delayed tool reply before the intervening user message only when the call ID is unique.',
    protocols: ['Chat Completions'],
    before: 'tool_calls [a] · user · tool a',
    after: 'tool_calls [a] · tool a · user',
  },
  {
    id: 'deepseek_tool_output_order',
    title: 'Restore a delayed Responses result',
    description:
      'Move a matching result back to its single call when user messages interrupt the pair.',
    protocols: ['Responses'],
    before: 'call a · user · output a',
    after: 'call a · output a · user',
  },
  {
    id: 'deepseek_empty_tool_separator',
    title: 'Remove empty assistant separators',
    description:
      'Remove an empty assistant message between a call and its matching result. Keep messages with metadata.',
    protocols: ['Responses'],
    before: 'call a · assistant [] · output a',
    after: 'call a · output a',
  },
  {
    id: 'deepseek_repeated_call_id',
    title: 'Disambiguate repeated call IDs',
    description:
      'Keep the first ID and rename later pairs only when every call has a unique result in a complete, stateless group.',
    protocols: ['Responses'],
    before:
      'call tool-call-0 · output tool-call-0 · call tool-call-0 · output tool-call-0',
    after:
      'call tool-call-0 · output tool-call-0 · call tool-call-0-replay-2 · output tool-call-0-replay-2',
  },
  {
    id: 'deepseek_missing_call_id',
    title: 'Restore missing tool call IDs',
    description:
      'Pair a single unmatched call and result. Only use a function name explicitly supplied by the call or its result.',
    protocols: ['Chat Completions'],
    before: 'lookup(id: a) · fetch(id: ?) · result(a) · result(?)',
    after: 'lookup(id: a) · fetch(id: b) · result(a) · result(b)',
  },
  {
    id: 'deepseek_thinking_alias',
    title: 'Normalize thinking aliases',
    description:
      'Translate equivalent thinking switches and effort names. Keep conflicting settings and unknown values unchanged.',
    protocols: ['Chat Completions', 'Messages', 'Responses'],
    before: 'thinking.type = off · reasoning.effort = off',
    after: 'thinking.type = disabled · reasoning.effort = none',
  },
  {
    id: 'deepseek_reduce_output_limit',
    title: 'Reduce an excessive output limit',
    description:
      'Retry once on the same key after an unbilled rejection with a verified token limit. Keep all input messages.',
    protocols: ['Chat Completions'],
    before: 'max_tokens = 4000 · 9000 + 4000 > 12000',
    after: 'max_tokens = 3000 · 9000 + 3000 = 12000',
  },
  {
    id: 'deepseek_inline_image',
    title: 'Retry rejected image URLs',
    description:
      'After an unbilled image error, fetch permitted URLs, check size limits and retry once with inline data.',
    protocols: ['Chat Completions'],
    before: 'image_url = https://example.org/photo.png',
    after: 'image_url = data:image/png;base64,…',
  },
  {
    id: 'deepseek_plain_reasoning_summary',
    title: 'Move plain reasoning summaries',
    description:
      'Move one unsigned assistant summary into an empty reasoning field. Leave signed or encrypted data intact.',
    protocols: ['Chat Completions'],
    before: 'content = [reasoning.summary, text]',
    after: 'reasoning_content = summary · content = [text]',
  },
  {
    id: 'deepseek_string_content',
    title: 'Wrap text fragments',
    description:
      'Convert strings inside content arrays to text blocks without changing their text.',
    protocols: ['Chat Completions', 'Messages'],
    before: 'content = ["abc"]',
    after: 'content = [{"type":"text","text":"abc"}]',
  },
  {
    id: 'deepseek_empty_assistant_text',
    title: 'Complete empty text blocks',
    description:
      'Add an empty text value to a lone assistant text block that has no other fields.',
    protocols: ['Chat Completions'],
    before: '{"type":"text"}',
    after: '{"type":"text","text":""}',
  },
  {
    id: 'deepseek_json_prompt',
    title: 'Complete the JSON instruction',
    description:
      'When JSON object output is requested but the prompt omits JSON, append a short instruction.',
    protocols: ['Chat Completions', 'Responses'],
    before: 'json_object · "…"',
    after: 'json_object · "…\\n\\nRespond with a JSON object."',
  },
] as const

export type Rule = (typeof rules)[number]
export type Protocol = Rule['protocols'][number]

export const modeLabels = {
  apply: 'Auto-fix',
  observe: 'Observe only',
  off: 'Off',
} as const

export const ruleNames = new Map<string, string>(
  rules.map((rule) => [rule.id, rule.title])
)
