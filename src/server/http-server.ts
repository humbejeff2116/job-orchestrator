// # Native HTTP server & URL router
import http from "node:http";

export function startServer(port: number, requestHandler: any) {
  // Pass the handler instance execution logic straight to the server context
  const server = http.createServer((req, res) => {
    requestHandler.handle(req, res);
  });

  server.listen(port, () => {
    console.log(
      `[HTTP Server] Web API gateway operational and listening on port ${port}`,
    );
  });

  return server;
}
