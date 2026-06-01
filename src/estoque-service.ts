import amqp from 'amqplib';

const RABBITMQ_URL = 'amqp://localhost:5672';
const EXCHANGE_ORIGEM = 'ingressos.v1.compra-solicitada';

// Nomes das filas e da DLQ (Dead Letter Queue)
const FILA_ESTOQUE = 'ingressos.v1.estoque-processamento';
const DLQ_EXCHANGE = 'ingressos.v1.dlx';
const FILA_DLQ = 'ingressos.v1.estoque-erro-dlq';

async function main() {
  const connection = await amqp.connect(RABBITMQ_URL);
  const channel = await connection.createChannel();

  // 1. CONFIGURAÇÃO DA DLQ (Para onde vão as mensagens problemáticas)
  // Criamos uma exchange dedicada a erros (Dead Letter Exchange)
  await channel.assertExchange(DLQ_EXCHANGE, 'fanout', { durable: true });
  await channel.assertQueue(FILA_DLQ, { durable: true });
  await channel.bindQueue(FILA_DLQ, DLQ_EXCHANGE, '');

  // 2. CONFIGURAÇÃO DA FILA PRINCIPAL DO ESTOQUE
  // Dizemos ao RabbitMQ que se esta fila rejeitar uma mensagem (nack), ela deve ser mandada para a DLQ
  await channel.assertQueue(FILA_ESTOQUE, {
    durable: true,
    deadLetterExchange: DLQ_EXCHANGE // Redirecionamento automático
  });

  // 3. O BINDING (Amarramos a fila do estoque na nossa Exchange Fan-out principal)
  await channel.bindQueue(FILA_ESTOQUE, EXCHANGE_ORIGEM, '');

  console.log(`📥 [Estoque] Aguardando eventos na fila '${FILA_ESTOQUE}'...`);

  // O prefetch garante que o consumidor só pegue 1 mensagem por vez, respeitando a sua capacidade
  channel.prefetch(1);

  // 4. CONSUMO DA FILA
  channel.consume(FILA_ESTOQUE, (msg) => {
    if (!msg) return;

    try {
      const evento = JSON.parse(msg.content.toString());
      console.log(`\n📦 [Estoque] Processando transação: ${evento.idTransacao}`);
      console.log(`   > Show: ${evento.showId} | Quantidade: ${evento.quantidade} | Setor: ${evento.setor}`);

      // SIMULAÇÃO DE ERRO CRÍTICO (Para testarmos a DLQ)
      // Se o cliente pedir uma quantidade negativa ou absurda, consideramos erro de dados corrompidos
      if (evento.quantidade <= 0 || evento.quantidade > 10) {
        throw new Error("Quantidade inválida ou suspeita de fraude!");
      }

      // Simula o tempo de processamento de escrita no Banco de Dados
      setTimeout(() => {
        console.log(`✅ [Estoque] Baixa concluída com sucesso para: ${evento.idTransacao}`);
        
        // Acknowledge (ack): Avisa o RabbitMQ que a mensagem foi processada e pode ser apagada
        channel.ack(msg);
      }, 1500);

    } catch (error: any) {
      console.error(`❌ [Estoque] Erro catastrófico ao processar evento: ${error.message}`);
      console.log(`➡️ [Estoque] Movendo mensagem para a DLQ para análise manual.`);

      // Negative Acknowledge (nack): Rejeita a mensagem.
      // O terceiro parâmetro 'false' diz para NÃO colocar de volta no topo da fila comum.
      // Como configuramos a deadLetterExchange ali em cima, o RabbitMQ joga ela direto na DLQ!
      channel.nack(msg, false, false);
    }
  });
}

main().catch(console.error);