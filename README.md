# 🎫 Plataforma de Ingressos - Event-Driven Architecture (EDA)

&emsp;Este projeto é uma simulação de alta fidelidade de uma plataforma de venda de ingressos para grandes shows de alta demanda. O sistema foi desenvolvido utilizando os conceitos de **Arquitetura Baseada em Eventos (EDA)** para garantir escalabilidade, resiliência de dados e desacoplamento completo entre os serviços.

## 🏗️ Desenho Geral da Arquitetura

&emsp;Em vez de uma comunicação síncrona tradicional (HTTP/REST) que causaria lentidão e quedas de banco de dados em picos de acesso, o sistema adota um modelo assíncrono coreografado através do **RabbitMQ** (Message Broker) e **Redis** (Cache de Estado).

## 🔄 Fluxo da Arquitetura

```text
[ POST /comprar ]
        │
        ▼
Checkout Service
        │
        │  (Publica 1 evento no Broker)
        ▼
Exchange Principal (Fan-out)
        │
        ├──────────────► Fila Estoque ──────────────► Estoque Service
        ├──────────────► Fila Pagamento ────────────► Pagamento Service
        └──────────────► Fila Notificação ──────────► Notificação Service
```

## 📌 Como funciona

1. O cliente envia uma requisição HTTP `POST /comprar` para o `Checkout Service`.
2. O `Checkout Service` recebe os dados da compra e publica um evento no broker.
3. Esse evento é enviado para a `Exchange Principal`, configurada no tipo `fanout`.
4. A exchange replica a mesma mensagem para múltiplas filas, uma para cada contexto de negócio.
5. Cada serviço consumidor processa sua própria cópia do evento de forma independente.

## 🧩 Serviços envolvidos

- `Checkout Service`: recebe a compra e publica o evento inicial.
- `Exchange Principal (Fan-out)`: replica o evento para todas as filas conectadas.
- `Fila Estoque`: encaminha a mensagem para o serviço de estoque.
- `Fila Pagamento`: encaminha a mensagem para o serviço de pagamento.
- `Fila Notificação`: encaminha a mensagem para o serviço de notificação.
- `Estoque Service`: processa reserva ou baixa de ingressos.
- `Pagamento Service`: processa a cobrança da compra.
- `Notificação Service`: dispara confirmação ou atualização para o cliente.

## 🛠️ Conceitos de EDA Aplicados

* **Desacoplamento de Tempo:** O cliente recebe uma resposta `202 Accepted` instantânea da API de Checkout. O processamento pesado de negócio acontece em segundo plano na esteira de mensageria.
* **Padrão Fan-out:** A exchange principal duplica e distribui o mesmo evento original para múltiplas filas de forma paralela e simultânea.
* **Idempotência (Proteção com Redis):** O serviço de pagamento utiliza travas atómicas com a flag `NX` baseadas no `idTransacao` (UUID) para impedir cobranças duplicadas no cartão do cliente em caso de reentrega de mensagens por falhas de rede.
* **Dead Letter Queue (DLQ):** Mensagens corrompidas ou inválidas (ex: quantidade de ingressos abusiva) são desviadas automaticamente pelo Broker para uma fila de erros isolada via `channel.nack()`, impedindo que "pílulas de veneno" travem o fluxo dos demais clientes legítimos.
* **Controle de Vazão (Prefetch):** O uso de `channel.prefetch(1)` garante que os consumidores processem apenas uma mensagem por vez, protegendo os microsserviços contra estouros de memória RAM (*Out of Memory*).
* **Consistência Eventual:** Os serviços convergem para o estado final de forma assíncrona. O e-mail de recebimento do pedido chega antes da confirmação final do gateway de pagamento, garantindo fluidez total na experiência do utilizador.

---

## 🚀 Estrutura do Código

- 1. Infraestrutura (`docker-compose.yml`)
- 2. Produtor: Checkout ([src/checkout.ts](src/checkout.ts))
- 3. Consumidor: Estoque com DLQ ([src/estoque-service.ts](src/estoque-service.ts))
- 4. Consumidor: Pagamento com Idempotência [(src/pagamento-service.ts)](src/pagamento-service.ts)
- 5. Consumidor: Notificação ([src/notificacao-service.ts](src/notificacao-service.ts))

## 📦 Como Executar o Projeto

### 1. Subir os containers

```bash
docker compose up -d
```

### 2. Instalar as dependências

```bash
npm install
```

### 3. Scripts do `package.json`

```json
"scripts": {
  "checkout": "tsx src/checkout.ts",
  "estoque": "tsx src/estoque-service.ts",
  "pagamento": "tsx src/pagamento-service.ts",
  "notificacao": "tsx src/notificacao-service.ts"
}
```

### 4. Executar os serviços

```bash
npm run checkout
npm run estoque
npm run pagamento
npm run notificacao
```

## 🧪 Roteiro de Testes Arquiteturais

### Cenário 1: Sucesso e fan-out

Efetue um `POST /comprar` com payload válido. Os três serviços consumidores devem reagir ao mesmo evento publicado pelo `Checkout Service`.

Resultado esperado:

- logs simultâneos do `Estoque Service`
- logs simultâneos do `Pagamento Service`
- logs simultâneos do `Notificação Service`
- evidência de paralelismo assíncrono por fan-out

### Cenário 2: Gatilho de DLQ

Envie um payload com `"quantidade": 99`.

Resultado esperado:

- o `Estoque Service` rejeita a mensagem
- a mensagem é desviada para a fila de erro isolada
- o fluxo dos demais microsserviços continua sem interrupção
- a validação pode ser feita no painel do RabbitMQ em `http://localhost:15672`

### Cenário 3: Validação de idempotência

No painel do RabbitMQ, abra a fila de pagamentos e use a opção `Publish Message` para reenviar um JSON contendo um `idTransacao` já processado anteriormente.

Resultado esperado:

- o `Pagamento Service` detecta duplicidade
- o evento é descartado com segurança
- nenhuma cobrança é reexecutada

