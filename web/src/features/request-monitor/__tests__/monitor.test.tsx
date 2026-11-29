/*
Copyright (C) 2023-2026 QuantumNous

This program is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License as
published by the Free Software Foundation, either version 3 of the
License, or (at your option) any later version.

This program is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
GNU Affero General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with this program. If not, see <https://www.gnu.org/licenses/>.

For commercial licensing, please contact support@quantumnous.com
*/
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { act } from 'react'
import { afterEach, expect, it, vi } from 'vitest'

import { api } from '@/lib/api'

import { RequestMonitor } from '..'
import type { MonitoredRequest } from '../api'
import { RequestBodies } from '../request-bodies'

const request = {
  id: 'request-123',
  started_at: '2026-10-12T08:00:00Z',
  duration_ms: 1234,
  method: 'POST',
  path: '/v1/chat/completions',
  model: 'test-model',
  user_id: 1,
  channel_id: 2,
  status: 200,
  bytes: 42,
  state: 'failed',
  client_error: '',
  stream_end: 'scanner_error',
  stream_outcome: '',
  truncated: false,
  upstreams: [
    {
      channel_id: 2,
      host: 'upstream.example',
      method: 'POST',
      started_at: '2026-10-12T08:00:00Z',
      headers_ms: 120,
      first_byte_ms: 119,
      duration_ms: 1200,
      status: 200,
      protocol: 'HTTP/2.0',
      request_id: 'upstream-123',
      reused: true,
      bytes: 42,
      end: 'unexpected_eof',
    },
  ],
  events: [],
} satisfies MonitoredRequest

const clients: QueryClient[] = []
function renderMonitor() {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  clients.push(client)
  render(
    <QueryClientProvider client={client}>
      <RequestMonitor />
    </QueryClientProvider>
  )
}
afterEach(() => {
  clients.splice(0).forEach((client) => client.clear())
  vi.restoreAllMocks()
  vi.useRealTimers()
})

it('列表和详情展示请求的用户及令牌名称，并将名称用于搜索和诊断复制', async () => {
  const recorded = {
    ...request,
    username: 'monitor-alice',
    token_id: 21,
    token_name: 'codex-cli',
  }
  const get = vi.spyOn(api, 'get').mockImplementation(async (url) => ({
    data: {
      success: true,
      data:
        url === '/api/performance/requests'
          ? { items: [recorded], capacity: 500, instance: 'node-1' }
          : recorded,
    },
  }))
  const user = userEvent.setup()
  const writeText = vi.spyOn(navigator.clipboard, 'writeText')
  renderMonitor()
  const row = await screen.findByRole('row', { name: /monitor-alice/ })
  expect(within(row).getByText('monitor-alice')).toBeVisible()
  expect(within(row).getByText('#1')).toBeVisible()
  expect(within(row).getByText('codex-cli')).toBeVisible()
  expect(within(row).getByText('#21')).toBeVisible()
  await user.type(
    screen.getByRole('textbox', {
      name: 'Search request ID, user, token, model or path',
    }),
    'codex-cli'
  )
  await user.click(screen.getByRole('button', { name: 'Search' }))
  await waitFor(() =>
    expect(get).toHaveBeenCalledWith('/api/performance/requests', {
      params: { q: 'codex-cli', state: '' },
    })
  )
  await user.click(screen.getByRole('button', { name: request.id }))
  const dialog = await screen.findByRole('dialog')
  expect(await within(dialog).findByText('monitor-alice')).toBeVisible()
  expect(within(dialog).getByText('codex-cli')).toBeVisible()
  expect(within(dialog).getByText('Token ID')).toBeVisible()
  expect(within(dialog).getByText('21')).toBeVisible()
  await user.click(
    within(dialog).getByRole('button', { name: 'Copy diagnostic JSON' })
  )
  await waitFor(() =>
    expect(writeText).toHaveBeenCalledWith(JSON.stringify(recorded, null, 2))
  )
})

it('请求详情展示原始正文、切换上游正文并复制，列表说明短期保留规则', async () => {
  const recorded = {
    ...request,
    bodies: [
      {
        direction: 'request',
        content: '{"input":"你好"}',
        encoding: 'utf-8',
        content_type: 'application/json',
        total_bytes: 18,
        truncated: false,
      },
      {
        direction: 'upstream_response',
        attempt: 1,
        channel_id: 5,
        content: 'data: {"type":"error"}\n\n',
        encoding: 'utf-8',
        content_type: 'text/event-stream',
        total_bytes: 25,
        truncated: true,
      },
    ],
  }
  vi.spyOn(api, 'get').mockImplementation(async (url) => ({
    data: {
      success: true,
      data:
        url === '/api/performance/requests'
          ? { items: [request], capacity: 500, instance: 'node-1' }
          : recorded,
    },
  }))
  const user = userEvent.setup()
  const writeText = vi.spyOn(navigator.clipboard, 'writeText')
  renderMonitor()
  await user.click(await screen.findByRole('button', { name: request.id }))
  const dialog = await screen.findByRole('dialog')
  expect(
    await within(dialog).findByRole('textbox', { name: 'Request body' })
  ).toHaveValue(recorded.bodies[0].content)
  expect(
    within(dialog).getByRole('textbox', { name: 'Request body' })
  ).toHaveAttribute('readonly')
  await user.click(within(dialog).getByRole('button', { name: 'Copy body' }))
  await waitFor(() =>
    expect(writeText).toHaveBeenCalledWith(recorded.bodies[0].content)
  )
  await user.click(
    within(dialog).getByRole('tab', { name: /Upstream response body/ })
  )
  expect(
    within(dialog).getByRole('textbox', { name: /Upstream response body/ })
  ).toHaveValue(recorded.bodies[1].content)
  expect(
    within(dialog).getByText('Body truncated at the capture limit.')
  ).toBeVisible()
  await user.click(
    within(dialog).getByRole('button', { name: 'Copy diagnostic JSON' })
  )
  await waitFor(() =>
    expect(writeText).toHaveBeenCalledWith(JSON.stringify(recorded, null, 2))
  )
})

it.each([
  ['capture_limit', 'Body truncated at the capture limit.'],
  ['timeout', 'timeout'],
])('补采因 %s 中止时显示字节数下限及原因', (reason, message) => {
  render(
    <RequestBodies
      data={{
        ...request,
        bodies: [
          {
            direction: 'request',
            encoding: 'utf-8',
            content: 'partial',
            total_bytes: 7,
            truncated: true,
            incomplete_reason: reason,
          },
        ],
      }}
    />
  )
  expect(screen.getByText(/≥ 7 B/)).toBeVisible()
  expect(screen.getByText(message, { exact: false })).toBeVisible()
})

it('正文被缓存容量限制淘汰时显示原因', async () => {
  vi.spyOn(api, 'get').mockImplementation(async (url) => ({
    data: {
      success: true,
      data:
        url === '/api/performance/requests'
          ? { items: [request], capacity: 500, instance: 'node-1' }
          : { ...request, bodies_unavailable: 'evicted' },
    },
  }))
  const user = userEvent.setup()
  renderMonitor()
  await user.click(await screen.findByRole('button', { name: request.id }))
  expect(
    await screen.findByText(
      'Bodies were evicted to keep the capture cache within its memory limit.'
    )
  ).toBeVisible()
})

it('收到详情时已过期的正文不会再次进入详情缓存', async () => {
  vi.spyOn(api, 'get').mockImplementation(async (url) => ({
    data: {
      success: true,
      data:
        url === '/api/performance/requests'
          ? { items: [request], capacity: 500, instance: 'node-1' }
          : {
              ...request,
              expires_at: '2020-01-01T00:00:00Z',
              bodies: [
                {
                  direction: 'request',
                  content: 'expired-body',
                  encoding: 'utf-8',
                  total_bytes: 12,
                  truncated: false,
                },
              ],
            },
    },
  }))
  const user = userEvent.setup()
  renderMonitor()
  await user.click(await screen.findByRole('button', { name: request.id }))
  expect(
    await screen.findByText('Body captures expired after 30 minutes.')
  ).toBeVisible()
  expect(
    screen.queryByRole('textbox', { name: 'Request body' })
  ).not.toBeInTheDocument()
  expect(
    clients[0].getQueryData<MonitoredRequest>([
      'request-monitor-detail',
      request.id,
    ])?.bodies
  ).toBeUndefined()
})

it('详情达到过期时间后清除正文，停止提供正文复制', async () => {
  const expires = Date.now() + 60_000
  vi.spyOn(api, 'get').mockImplementation(async (url) => ({
    data: {
      success: true,
      data:
        url === '/api/performance/requests'
          ? { items: [request], capacity: 500, instance: 'node-1' }
          : {
              ...request,
              expires_at: new Date(expires).toISOString(),
              bodies: [
                {
                  direction: 'request',
                  content: 'short-lived-body',
                  encoding: 'utf-8',
                  total_bytes: 16,
                  truncated: false,
                },
              ],
            },
    },
  }))
  const user = userEvent.setup()
  renderMonitor()
  await user.click(await screen.findByRole('button', { name: request.id }))
  expect(
    await screen.findByRole('textbox', { name: 'Request body' })
  ).toHaveValue('short-lived-body')
  vi.useFakeTimers()
  await act(async () => {
    vi.setSystemTime(expires + 1)
    // 触发组件重新计算到期时间。
    window.dispatchEvent(new Event('focus'))
    await vi.advanceTimersByTimeAsync(0)
  })
  expect(
    screen.queryByRole('textbox', { name: 'Request body' })
  ).not.toBeInTheDocument()
  expect(
    screen.queryByRole('button', { name: 'Copy body' })
  ).not.toBeInTheDocument()
})

it('筛选请求并打开 HTTP 200 但流中断的详情', async () => {
  const get = vi.spyOn(api, 'get').mockImplementation(async (url) => ({
    data: {
      success: true,
      data:
        url === '/api/performance/requests'
          ? { items: [request], capacity: 500, instance: 'node-1' }
          : request,
    },
  }))
  const user = userEvent.setup()
  renderMonitor()
  await user.type(
    screen.getByRole('textbox', {
      name: 'Search request ID, user, token, model or path',
    }),
    'test-model'
  )
  await user.click(screen.getByRole('button', { name: 'Search' }))
  await user.selectOptions(
    screen.getByRole('combobox', { name: 'Request status' }),
    'failed'
  )
  await waitFor(() =>
    expect(get).toHaveBeenCalledWith('/api/performance/requests', {
      params: { q: 'test-model', state: 'failed' },
    })
  )
  await user.click(await screen.findByRole('button', { name: 'request-123' }))
  const dialog = await screen.findByRole('dialog')
  expect(await within(dialog).findByText('unexpected_eof')).toBeVisible()
  expect(within(dialog).getByText('Failed')).toBeVisible()
  expect(within(dialog).getByText('scanner_error / —')).toBeVisible()
  expect(
    within(dialog).getByText('Username').nextElementSibling
  ).toHaveTextContent('—')
  expect(
    within(dialog).getByText('Token name').nextElementSibling
  ).toHaveTextContent('—')
  expect(
    within(dialog).getByText('Stream error details').nextElementSibling
  ).toHaveTextContent('—')
  expect(
    within(dialog).getByText('Client connection error details')
      .nextElementSibling
  ).toHaveTextContent('—')
  expect(
    within(dialog).getByRole('columnheader', { name: 'Error details' })
  ).toBeVisible()
  expect(
    within(dialog).getByRole('button', { name: /Copy diagnostic JSON/ })
  ).toBeEnabled()
  await user.keyboard('{Escape}')
  await waitFor(() =>
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
  )
})

it('空列表显示采集范围和空状态，并允许暂停及恢复刷新', async () => {
  vi.spyOn(api, 'get').mockResolvedValue({
    data: {
      success: true,
      data: { items: [], capacity: 500, instance: 'node-1' },
    },
  })
  const user = userEvent.setup()
  renderMonitor()
  expect(
    await screen.findByText(
      'No matching requests. Send an API request or change the filters.'
    )
  ).toBeVisible()
  expect(screen.getByText(/Records are cleared on restart/)).toBeVisible()
  await user.click(screen.getByRole('button', { name: 'Pause refresh' }))
  expect(screen.getByRole('button', { name: 'Resume refresh' })).toBeVisible()
  await user.click(screen.getByRole('button', { name: 'Resume refresh' }))
  expect(screen.getByRole('button', { name: 'Pause refresh' })).toBeVisible()
})

it('业务错误显示错误状态而不是空列表，重试后恢复', async () => {
  vi.spyOn(api, 'get')
    .mockResolvedValueOnce({ data: { success: false, message: 'Unavailable' } })
    .mockResolvedValue({
      data: {
        success: true,
        data: { items: [], capacity: 500, instance: 'node-1' },
      },
    })
  const user = userEvent.setup()
  renderMonitor()
  await user.click(await screen.findByRole('button', { name: 'Retry' }))
  expect(
    await screen.findByText(
      'No matching requests. Send an API request or change the filters.'
    )
  ).toBeVisible()
})

it('详情已过期时显示说明且不展示之前的请求内容', async () => {
  vi.spyOn(api, 'get').mockImplementation(async (url) => {
    if (url !== '/api/performance/requests') {
      throw Object.assign(new Error('Not Found'), { response: { status: 404 } })
    }
    return {
      data: {
        success: true,
        data: { items: [request], capacity: 500, instance: 'node-1' },
      },
    }
  })
  const user = userEvent.setup()
  renderMonitor()
  await user.click(await screen.findByRole('button', { name: 'request-123' }))
  const dialog = await screen.findByRole('dialog')
  expect(
    await within(dialog).findByText(
      'Request record expired or belongs to another instance'
    )
  ).toBeVisible()
  expect(within(dialog).queryByText('upstream.example')).not.toBeInTheDocument()
})

it('连接保持时展示独立的已完成生成，并可跳转详情和返回父连接', async () => {
  const child: MonitoredRequest = {
    ...request,
    id: 'connection-1-ws-0',
    parent_id: 'connection-1',
    kind: 'ws_request',
    state: 'completed',
    stream_end: 'done',
    stream_outcome: 'completed',
  }
  const socket = {
    messages_in: 2,
    messages_out: 3,
    bytes_in: 100,
    bytes_out: 200,
    last_activity: '2026-10-13T08:00:00Z',
    close_code: 0,
    error: '',
  }
  const parent: MonitoredRequest = {
    ...request,
    id: 'connection-1',
    kind: 'websocket',
    state: 'running',
    status: 101,
    stream_end: '',
    stream_outcome: '',
    websocket: {
      client: socket,
      upstream: socket,
      close_source: '',
      gateway_close_code: 0,
    },
  }
  vi.spyOn(api, 'get').mockImplementation(async (url) => {
    if (url === '/api/performance/requests') {
      return {
        data: {
          success: true,
          data: { items: [parent, child], capacity: 500, instance: 'node-1' },
        },
      }
    }
    return {
      data: { success: true, data: url.endsWith('ws-0') ? child : parent },
    }
  })
  const user = userEvent.setup()
  renderMonitor()
  await user.click(await screen.findByRole('button', { name: 'connection-1' }))
  const dialog = await screen.findByRole('dialog')
  expect(await within(dialog).findByText('Connection open')).toBeVisible()
  expect(within(dialog).getByText('Received messages')).toBeVisible()
  await user.click(
    await within(dialog).findByRole('button', { name: child.id })
  )
  expect(await within(dialog).findByText('done / completed')).toBeVisible()
  expect(within(dialog).queryByText('Connection open')).not.toBeInTheDocument()
  await user.click(within(dialog).getByRole('button', { name: parent.id }))
  expect(await within(dialog).findByText('Connection open')).toBeVisible()
})

it('WebSocket 生成读取失败时展示具体流错误，并将错误详情复制到诊断 JSON', async () => {
  const failed = {
    ...request,
    id: 'connection-1-ws-0',
    parent_id: 'connection-1',
    kind: 'ws_request',
    stream_error: 'websocket: close 1006 (abnormal closure): unexpected EOF',
    client_error: 'write_error',
    client_error_detail: 'write tcp: broken pipe',
    upstreams: [
      {
        ...request.upstreams[0],
        method: 'GET',
        status: 101,
        protocol: 'WebSocket',
        end: 'handshake_complete',
      },
    ],
  } satisfies MonitoredRequest
  vi.spyOn(api, 'get').mockImplementation(async (url) => ({
    data: {
      success: true,
      data:
        url === '/api/performance/requests'
          ? { items: [failed], capacity: 500, instance: 'node-1' }
          : failed,
    },
  }))
  const user = userEvent.setup()
  const writeText = vi.spyOn(navigator.clipboard, 'writeText')
  renderMonitor()
  await user.click(await screen.findByRole('button', { name: failed.id }))
  const dialog = await screen.findByRole('dialog')
  expect(await within(dialog).findByText(failed.stream_error)).toBeVisible()
  expect(within(dialog).getByText(failed.client_error_detail)).toBeVisible()
  expect(within(dialog).getByText('scanner_error / —')).toBeVisible()
  expect(
    within(dialog).getByText(
      'HTTP 101 / handshake_complete only confirms the WebSocket handshake. Check connection and stream error details for interruptions.'
    )
  ).toBeVisible()
  await user.click(
    within(dialog).getByRole('button', { name: 'Copy diagnostic JSON' })
  )
  await waitFor(() =>
    expect(writeText).toHaveBeenCalledWith(JSON.stringify(failed, null, 2))
  )
})

it.each([
  {
    outcome: 'incomplete',
    details: {
      event: 'response.incomplete',
      response_id: 'resp-limit',
      incomplete_reason: 'max_output_tokens',
    },
    visible: ['response.incomplete', 'resp-limit', 'max_output_tokens'],
  },
  {
    outcome: 'failed',
    details: {
      event: 'error',
      error_code: 'rate_limit_exceeded',
      error_type: 'rate_limit_error',
      error_status: 429,
      error_message: 'Too many requests.\nPlease retry later.',
      error_param: 'model',
      truncated: true,
    },
    visible: ['rate_limit_exceeded', 'rate_limit_error', '429', 'model'],
  },
])('展示 $outcome 的协议诊断并复制完整 JSON', async (testCase) => {
  const failed = {
    ...request,
    kind: 'ws_request',
    stream_end: 'done',
    stream_outcome: testCase.outcome,
    stream_details: testCase.details,
  }
  vi.spyOn(api, 'get').mockImplementation(async (url) => ({
    data: {
      success: true,
      data:
        url === '/api/performance/requests'
          ? { items: [failed], capacity: 500, instance: 'node-1' }
          : failed,
    },
  }))
  const user = userEvent.setup()
  const writeText = vi.spyOn(navigator.clipboard, 'writeText')
  renderMonitor()
  await user.click(await screen.findByRole('button', { name: failed.id }))
  const dialog = await screen.findByRole('dialog')
  for (const value of testCase.visible) {
    expect(await within(dialog).findByText(value)).toBeVisible()
  }
  if (testCase.details.error_message) {
    expect(within(dialog).getByText(/Too many requests/)).toHaveClass(
      'whitespace-pre-wrap',
      'break-all'
    )
    expect(
      within(dialog).getByText(
        'Some diagnostic events were truncated to limit memory use.'
      )
    ).toBeVisible()
  }
  await user.click(
    within(dialog).getByRole('button', { name: 'Copy diagnostic JSON' })
  )
  await waitFor(() =>
    expect(writeText).toHaveBeenCalledWith(JSON.stringify(failed, null, 2))
  )
})

it('WebSocket 连接失败时展示双方连接和上游错误详情，并允许长错误换行', async () => {
  const socket = {
    messages_in: 2,
    messages_out: 3,
    bytes_in: 100,
    bytes_out: 200,
    last_activity: '2026-10-13T08:00:00Z',
    close_code: 1006,
    error: 'unexpected_eof',
  }
  const parent: MonitoredRequest = {
    ...request,
    id: 'connection-1',
    kind: 'websocket',
    status: 101,
    upstreams: [
      {
        ...request.upstreams[0],
        error_detail: 'read tcp: connection reset by peer',
      },
    ],
    websocket: {
      client: { ...socket, error_detail: 'write tcp: broken pipe' },
      upstream: {
        ...socket,
        error_detail:
          'websocket: close 1006 (abnormal closure): unexpected EOF\nThe upstream connection closed before the response completed.',
      },
      close_source: 'upstream',
      gateway_close_code: 1011,
    },
  }
  vi.spyOn(api, 'get').mockImplementation(async (url) => ({
    data: {
      success: true,
      data:
        url === '/api/performance/requests'
          ? { items: [parent], capacity: 500, instance: 'node-1' }
          : parent,
    },
  }))
  const user = userEvent.setup()
  renderMonitor()
  await user.click(await screen.findByRole('button', { name: parent.id }))
  const dialog = await screen.findByRole('dialog')
  expect(
    await within(dialog).findByText('write tcp: broken pipe')
  ).toBeVisible()
  const upstreamError = within(dialog).getByText(
    /The upstream connection closed/
  )
  expect(upstreamError).toBeVisible()
  expect(upstreamError.parentElement).toHaveClass(
    'whitespace-pre-wrap',
    'break-all'
  )
  expect(
    within(dialog).getByText('read tcp: connection reset by peer')
  ).toBeVisible()
})
