import { inflateSync } from 'node:zlib';

const origin = new URL(process.argv[2] ?? 'https://api.nostrmash.com');
const endpoint = new URL('/primal/ws/v1', origin);
endpoint.protocol = origin.protocol === 'https:' ? 'wss:' : 'ws:';

async function probeReadiness() {
  const response = await fetch(new URL('/ready', origin), {
    redirect: 'error',
    signal: AbortSignal.timeout(6000),
  });
  if (!response.ok) throw new Error(`readiness returned HTTP ${response.status}`);
  const body = await response.json();
  if (body.status !== 'ready') throw new Error('readiness did not report ready');
  console.log('Readiness passed');
}

async function findStoredNote() {
  const response = await fetch(new URL('/api/v1/discovery/notes/trending?limit=1', origin), {
    redirect: 'error',
    signal: AbortSignal.timeout(6000),
  });
  if (!response.ok) throw new Error(`note discovery returned HTTP ${response.status}`);
  const body = await response.json();
  const id = body.notes?.[0]?.event_id;
  if (!/^[0-9a-f]{64}$/.test(id ?? '')) throw new Error('note discovery returned no valid event ID');
  return id;
}

function probePrimal(noteID) {
  const requests = [
    { verb: 'set_primal_protocol', args: { compression: 'zlib' } },
    { verb: 'get_default_app_settings', args: { client: 'primal-ios' }, kind: 10000103 },
    { verb: 'events', args: { event_ids: [noteID] }, kind: 1 },
  ];
  return new Promise((resolve, reject) => {
    const socket = new WebSocket(endpoint);
    socket.binaryType = 'arraybuffer';
    let index = 0;
    let matched = false;
    let finished = false;
    const timeout = setTimeout(() => finish(new Error('Primal WebSocket timed out')), 15000);

    function finish(error) {
      if (finished) return;
      finished = true;
      clearTimeout(timeout);
      socket.close();
      if (error) reject(error);
      else resolve();
    }

    function subscription() {
      return `availability-${index}`;
    }

    function request() {
      const current = requests[index];
      matched = current.kind === undefined;
      socket.send(JSON.stringify(['REQ', subscription(), { cache: [current.verb, current.args] }]));
    }

    function match(event) {
      const kind = requests[index].kind;
      if (event?.kind === kind && (kind !== 1 || event.id === noteID)) matched = true;
    }

    socket.addEventListener('open', request);
    socket.addEventListener('error', () => finish(new Error('Primal WebSocket connection failed')));
    socket.addEventListener('close', ({ code }) => finish(new Error(`Primal WebSocket closed early (${code})`)));
    socket.addEventListener('message', ({ data }) => {
      if (finished) return;
      const binary = typeof data !== 'string';
      let frame;
      try {
        const payload = binary ? inflateSync(Buffer.from(data), { maxOutputLength: 2 * 1024 * 1024 }) : data;
        frame = JSON.parse(payload);
      } catch {
        finish(new Error('Primal WebSocket returned an invalid frame'));
        return;
      }
      try {
        if (!Array.isArray(frame)) throw new Error('Primal WebSocket returned an invalid frame');
        const [type, id, result] = frame;
        const current = requests[index];
        if (type === 'NOTICE' || (type === 'CLOSED' && id === subscription())) {
          throw new Error(`Primal rejected ${current.verb}`);
        }
        if (id !== subscription()) return;
        if (binary && type === 'EVENTS' && Array.isArray(result)) result.forEach(match);
        if (type !== 'EOSE') return;
        if (!matched) throw new Error(`Primal ${current.verb} did not return compressed kind ${current.kind}`);
        console.log(`Primal ${current.verb} passed`);
        socket.send(JSON.stringify(['CLOSE', id]));
        index++;
        if (index === requests.length) finish();
        else request();
      } catch (error) {
        finish(error);
      }
    });
  });
}

try {
  await probeReadiness();
  await probePrimal(await findStoredNote());
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
