import { SdkError, SdkErrorCode } from '@modelcontextprotocol/core-internal';
import { CallToolResultSchema } from '@modelcontextprotocol/core-internal';
import type { Mock } from 'vitest';

import { Client } from '../../src/client/client';
import { StreamableHTTPClientTransport } from '../../src/client/streamableHttp';

const INIT_RESULT = {
    protocolVersion: '2025-11-25',
    capabilities: { tools: {} },
    serverInfo: { name: 'test-server', version: '1.0.0' }
};

function sseStream(chunks: string[], mode: 'close' | 'error' = 'close', error = new Error('network drop')): ReadableStream<Uint8Array> {
    const encoder = new TextEncoder();
    return new ReadableStream<Uint8Array>({
        start(controller) {
            for (const chunk of chunks) {
                controller.enqueue(encoder.encode(chunk));
            }
            queueMicrotask(() => {
                if (mode === 'error') {
                    controller.error(error);
                } else {
                    controller.close();
                }
            });
        }
    });
}

async function connectWithFetchMock(fetchMock: Mock, reconnectionOptions?: ConstructorParameters<typeof StreamableHTTPClientTransport>[1]) {
    fetchMock.mockResolvedValueOnce({
        ok: true,
        status: 200,
        headers: new Headers({ 'content-type': 'application/json', 'mcp-session-id': 'sess-1' }),
        json: async () => ({ jsonrpc: '2.0', id: 0, result: INIT_RESULT })
    });
    fetchMock.mockResolvedValueOnce({
        ok: true,
        status: 202,
        headers: new Headers(),
        text: async () => ''
    });
    const transport = new StreamableHTTPClientTransport(new URL('http://localhost:1234/mcp'), reconnectionOptions);
    const client = new Client({ name: 'test-client', version: '1.0.0' });
    await client.connect(transport);
    return { client, transport };
}

describe('StreamableHTTP POST SSE premature end (#2739)', () => {
    let fetchMock: Mock;

    beforeEach(() => {
        fetchMock = vi.spyOn(globalThis, 'fetch') as Mock;
        // Decline standalone GET SSE stream with 405 so POST streams are tested in isolation.
        fetchMock.mockImplementation((_url, init?: RequestInit) => {
            if (init?.method === 'GET') {
                return Promise.resolve({ ok: false, status: 405, headers: new Headers(), text: async () => '' });
            }
            return Promise.reject(new Error(`Unexpected fetch: ${init?.method}`));
        });
    });

    afterEach(() => {
        vi.restoreAllMocks();
    });

    it('rejects a pending request promptly when its unprimed POST SSE stream closes cleanly (EOF) before responding', async () => {
        const { client, transport } = await connectWithFetchMock(fetchMock);
        try {
            fetchMock.mockResolvedValueOnce({
                ok: true,
                status: 200,
                headers: new Headers({ 'content-type': 'text/event-stream' }),
                body: sseStream(
                    ['data: {"jsonrpc":"2.0","method":"notifications/progress","params":{"progressToken":1,"progress":1}}\n\n'],
                    'close'
                )
            });

            const started = Date.now();
            await expect(
                client.request({ method: 'tools/call', params: { name: 'slow_tool', arguments: {} } }, CallToolResultSchema, {
                    timeout: 5_000
                })
            ).rejects.toSatisfy((error: unknown) => error instanceof SdkError && error.code === SdkErrorCode.ConnectionClosed);
            expect(Date.now() - started).toBeLessThan(1_500);
        } finally {
            await transport.close().catch(() => {});
        }
    });

    it('rejects a pending request promptly when its unprimed POST SSE stream errors before responding', async () => {
        const { client, transport } = await connectWithFetchMock(fetchMock);
        try {
            const onerror = vi.fn();
            transport.onerror = onerror;
            fetchMock.mockResolvedValueOnce({
                ok: true,
                status: 200,
                headers: new Headers({ 'content-type': 'text/event-stream' }),
                body: sseStream(
                    ['data: {"jsonrpc":"2.0","method":"notifications/message","params":{"level":"info","data":"hi"}}\n\n'],
                    'error',
                    new Error('socket reset')
                )
            });

            const started = Date.now();
            await expect(
                client.request({ method: 'tools/call', params: { name: 'failing_tool', arguments: {} } }, CallToolResultSchema, {
                    timeout: 5_000
                })
            ).rejects.toSatisfy((error: unknown) => error instanceof SdkError && error.code === SdkErrorCode.ConnectionClosed);
            expect(Date.now() - started).toBeLessThan(1_500);
            expect(onerror).toHaveBeenCalled();
        } finally {
            await transport.close().catch(() => {});
        }
    });

    it('resolves normally when a POST SSE stream emits notifications followed by the matching JSON-RPC response and closes', async () => {
        const { client, transport } = await connectWithFetchMock(fetchMock);
        try {
            const notifications: string[] = [];
            client.fallbackNotificationHandler = async n => {
                notifications.push(n.method);
            };
            fetchMock.mockImplementationOnce((_url, init?: RequestInit) => {
                const body = JSON.parse(String(init?.body)) as { id: number };
                return Promise.resolve({
                    ok: true,
                    status: 200,
                    headers: new Headers({ 'content-type': 'text/event-stream' }),
                    body: sseStream(
                        [
                            'data: {"jsonrpc":"2.0","method":"notifications/tools/list_changed","params":{}}\n\n',
                            `data: ${JSON.stringify({ jsonrpc: '2.0', id: body.id, result: { content: [{ type: 'text', text: 'ok' }] } })}\n\n`
                        ],
                        'close'
                    )
                });
            });

            const result = await client.request(
                { method: 'tools/call', params: { name: 'good_tool', arguments: {} } },
                CallToolResultSchema,
                { timeout: 5_000 }
            );
            expect(result).toEqual({ content: [{ type: 'text', text: 'ok' }] });
            expect(notifications).toContain('notifications/tools/list_changed');
        } finally {
            await transport.close().catch(() => {});
        }
    });

    it('waits for GET resume on a primed POST SSE stream and resolves when the resumed stream delivers the response', async () => {
        const { client, transport } = await connectWithFetchMock(fetchMock, {
            reconnectionOptions: {
                initialReconnectionDelay: 10,
                maxReconnectionDelay: 50,
                reconnectionDelayGrowFactor: 1,
                maxRetries: 2
            }
        });
        try {
            let reqId = -1;
            fetchMock.mockImplementation((_url, init?: RequestInit) => {
                const headers = new Headers(init?.headers);
                if (init?.method === 'POST') {
                    reqId = (JSON.parse(String(init.body)) as { id: number }).id;
                    return Promise.resolve({
                        ok: true,
                        status: 200,
                        headers: new Headers({ 'content-type': 'text/event-stream' }),
                        body: sseStream(['id: ev-1\ndata: \n\n'], 'close')
                    });
                }
                if (init?.method === 'GET' && headers.get('last-event-id') === 'ev-1') {
                    return Promise.resolve({
                        ok: true,
                        status: 200,
                        headers: new Headers({ 'content-type': 'text/event-stream' }),
                        body: sseStream(
                            [
                                `data: ${JSON.stringify({ jsonrpc: '2.0', id: reqId, result: { content: [{ type: 'text', text: 'resumed' }] } })}\n\n`
                            ],
                            'close'
                        )
                    });
                }
                return Promise.resolve({ ok: false, status: 405, headers: new Headers(), text: async () => '' });
            });

            const result = await client.request(
                { method: 'tools/call', params: { name: 'resumable_tool', arguments: {} } },
                CallToolResultSchema,
                { timeout: 5_000 }
            );
            expect(result).toEqual({ content: [{ type: 'text', text: 'resumed' }] });
        } finally {
            await transport.close().catch(() => {});
        }
    });

    it('rejects a pending request promptly when a primed POST SSE stream exhausts reconnect retries', async () => {
        const { client, transport } = await connectWithFetchMock(fetchMock, {
            reconnectionOptions: {
                initialReconnectionDelay: 10,
                maxReconnectionDelay: 20,
                reconnectionDelayGrowFactor: 1,
                maxRetries: 1
            }
        });
        try {
            fetchMock.mockImplementation((_url, init?: RequestInit) => {
                const headers = new Headers(init?.headers);
                if (init?.method === 'POST') {
                    return Promise.resolve({
                        ok: true,
                        status: 200,
                        headers: new Headers({ 'content-type': 'text/event-stream' }),
                        body: sseStream(['id: ev-1\ndata: \n\n'], 'close')
                    });
                }
                if (init?.method === 'GET' && headers.get('last-event-id') === 'ev-1') {
                    return Promise.resolve({
                        ok: false,
                        status: 503,
                        statusText: 'Service Unavailable',
                        headers: new Headers(),
                        text: async () => ''
                    });
                }
                return Promise.resolve({ ok: false, status: 405, headers: new Headers(), text: async () => '' });
            });

            const started = Date.now();
            await expect(
                client.request({ method: 'tools/call', params: { name: 'dead_resume', arguments: {} } }, CallToolResultSchema, {
                    timeout: 5_000
                })
            ).rejects.toSatisfy((error: unknown) => error instanceof SdkError && error.code === SdkErrorCode.ConnectionClosed);
            expect(Date.now() - started).toBeLessThan(1_500);
        } finally {
            await transport.close().catch(() => {});
        }
    });

    it('fires onRequestStreamEnd when send() with resumptionToken hits 405 or 500 on the resume GET', async () => {
        const transport = new StreamableHTTPClientTransport(new URL('http://localhost:1234/mcp'));
        const onStreamEnd405 = vi.fn();
        const onStreamEnd500 = vi.fn();
        fetchMock.mockResolvedValueOnce({
            ok: false,
            status: 405,
            headers: new Headers(),
            text: async () => ''
        });

        await transport.start();
        try {
            await transport.send(
                { jsonrpc: '2.0', method: 'tools/call', id: 99, params: { name: 'resume_me', arguments: {} } },
                { resumptionToken: 'ev-42', onRequestStreamEnd: onStreamEnd405 }
            );
            await vi.waitFor(() => expect(onStreamEnd405).toHaveBeenCalledTimes(1));

            fetchMock.mockResolvedValueOnce({
                ok: false,
                status: 500,
                statusText: 'Internal Server Error',
                headers: new Headers(),
                text: async () => ''
            });
            await transport.send(
                { jsonrpc: '2.0', method: 'tools/call', id: 100, params: { name: 'resume_500', arguments: {} } },
                { resumptionToken: 'ev-43', onRequestStreamEnd: onStreamEnd500 }
            );
            await vi.waitFor(() => expect(onStreamEnd500).toHaveBeenCalledTimes(1));
        } finally {
            await transport.close().catch(() => {});
        }
    });
});
