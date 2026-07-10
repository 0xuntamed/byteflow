import net from "node:net";
import { once } from "node:events";

const host = process.env.BYTEFLOW_TCP_HOST ?? "127.0.0.1";
const port = Number(process.env.BYTEFLOW_TCP_PORT ?? 9000);
const lines = Number(process.env.SMOKE_TCP_LINES ?? 1000);
const socket = net.createConnection({ host, port });

await once(socket, "connect");

for (let index = 0; index < lines; index += 1) {
  const payload = JSON.stringify({
    level: index % 2 === 0 ? "info" : "debug",
    message: `smoke-${index}`,
    timestamp: new Date().toISOString()
  });

  if (!socket.write(`${payload}\n`)) {
    await once(socket, "drain");
  }
}

socket.end();
await once(socket, "close");
console.log(`Sent ${lines} JSON log lines to tcp://${host}:${port}`);
