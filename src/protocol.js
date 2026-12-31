/** Format delivery text for a DSH session when peer messages are pushed. */
export function formatIncomingMessages(messages, roomId) {
  if (messages.length === 1) {
    const message = messages[0]
    return [
      `[parallel-work] Message ${message.id} from ${message.from.name} (${message.from.harness}) in room ${roomId}:`,
      message.body,
      '',
      `Reply with parallel_work_send to=${message.from.name}. All peers have equal authority; there is no lead or subagent tree.`,
    ].join('\n')
  }
  const body = messages.map(message => [
    `--- Message ${message.id} from ${message.from.name} (${message.from.harness}) ---`,
    message.body,
  ].join('\n')).join('\n')
  return [
    `[parallel-work] ${messages.length} new messages in room ${roomId}:`,
    body,
    '',
    'Reply with parallel_work_send to=<peer>. All peers have equal authority; there is no lead or subagent tree.',
  ].join('\n')
}

/** Prompt section for a joined DSH peer. */
export function peerPrompt({ name, roomId, unread }) {
  const unreadLine = unread > 0 ? ` You have ${unread} unread peer message${unread === 1 ? '' : 's'}.` : ''
  return [
    `Parallel work is enabled. You are peer "${name}" in room "${roomId}" and can talk directly with peers running in DeepSeek Harness, Claude Code, Codex, agy, or another MCP-capable harness.`,
    'All peers have equal authority: there is no lead, parent, or subagent tree, and the plugin never creates subagents. Coordinate directly with the peer who owns the relevant work instead of waiting for assignment.',
    `Use parallel_work_list to see peers, parallel_work_send to message one peer or broadcast, parallel_work_inbox to read or wait, and parallel_work_join to change your name. Messages addressed to you, including broadcasts, are delivered into this conversation automatically.${unreadLine}`,
  ].join('\n')
}

/** Build the durable user message a DSH agent receives for peer messages. */
export function wakeMessage(messages, roomId, idFactory) {
  const senders = [...new Set(messages.map(message => message.from.name))]
  return {
    id: idFactory(),
    role: 'user',
    content: [{ type: 'text', text: formatIncomingMessages(messages, roomId) }],
    source: {
      kind: 'parallel-work',
      form: 'relay',
      room: roomId,
      ids: messages.map(message => message.id),
      senders,
    },
  }
}
