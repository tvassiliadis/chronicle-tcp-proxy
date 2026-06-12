# Chronicle TCP Proxy

Proxy TCP em Java para o modelo:

```text
N clientes -> Proxy -> N conexões independentes com o servidor
```

Cada cliente conectado ganha:

- uma conexão TCP própria com o servidor upstream;
- uma Chronicle Queue própria;
- uma thread `FeedReader`: servidor -> queue;
- uma thread `ClientWriter`: queue -> cliente.

Assim, os dados de clientes diferentes nunca são misturados nem compartilhados.

## Requisitos

- Windows, Linux ou macOS
- Java 17+
- Maven 3.9+

## Build

```powershell
mvn clean package
```

O JAR final ficará em:

```text
target/chronicle-tcp-proxy-1.0.0.jar
```

## Execução no Windows

Exemplo:

```powershell
java -jar target/chronicle-tcp-proxy-1.0.0.jar `
  --listen 7000 `
  --upstream-host 10.0.0.50 `
  --upstream-port 9000 `
  --queue-root C:\temp\marketdata-proxy-queues `
  --max-queue-mb 1024 `
  --delete-queue-on-close true
```

O cliente conecta em `localhost:7000`. Para cada cliente, o proxy abre uma nova conexão para `10.0.0.50:9000`.

## Parâmetros

| Parâmetro | Default | Descrição |
|---|---:|---|
| `--listen` | `9000` | Porta local do proxy |
| `--upstream-host` | `127.0.0.1` | Host/IP do servidor de market data |
| `--upstream-port` | `9100` | Porta do servidor de market data |
| `--queue-root` | `./queues` | Diretório raiz das queues |
| `--max-queue-mb` | `1024` | Limite de disco por sessão |
| `--delete-queue-on-close` | `true` | Remove a queue da sessão quando o cliente cai |
| `--socket-read-buffer` | `1048576` | Buffer SO de leitura |
| `--socket-write-buffer` | `1048576` | Buffer SO de escrita |

## Observação importante sobre framing

Este exemplo grava na queue cada bloco lido do TCP. Para produção, o ideal é substituir `readFromSocket()` por um parser que reconheça mensagens completas do seu protocolo:

- FIX;
- SBE;
- mensagens binárias com header de tamanho;
- mensagens terminadas por delimitador;
- protocolo proprietário.

TCP é stream, não preserva fronteiras de mensagem. Para market data real, esta adaptação é essencial.

## Política de cliente lento

A versão atual desconecta a sessão quando o diretório da queue passa de `--max-queue-mb`.

Alternativas possíveis:

- pular o cliente para o final da queue;
- descartar mensagens antigas;
- enviar snapshot e voltar ao live stream;
- manter replay completo.

## Próximos passos recomendados para produção

- trocar uma thread por sessão por Netty/EventLoop se houver muitos clientes;
- adicionar métricas Prometheus/JMX;
- adicionar TLS, autenticação e allowlist;
- implementar parser de framing do protocolo real;
- adicionar gzip/lz4/zstd se o protocolo permitir compressão no payload;
- criar serviço Windows via NSSM ou WinSW.
