import amqp from 'amqplib';
import Redis from 'ioredis';

const RABBITMQ_URL = 'amqp://localhost:5672';
const EXCHANGE_ORIGEM = 'ingressos.v1.compra-solicitada';
const FILA_PAGAMENTO = 'ingressos.v1.pagamento-processamento';

// Conexão com o Redis (Sobe automaticamente no Docker na porta 6379)
const redis = new Redis({ host: 'localhost', port: 6379 }); //registra tudo ultrarápido

async function main() {
  const connection = await amqp.connect(RABBITMQ_URL);
  const channel = await connection.createChannel();

  // 1. DECLARAÇÃO DA FILA DE PAGAMENTO
  await channel.assertQueue(FILA_PAGAMENTO, { durable: true });

  // 2. O BINDING (Como a nossa Exchange é Fan-out, ela vai clonar o evento para aqui também!)
  await channel.bindQueue(FILA_PAGAMENTO, EXCHANGE_ORIGEM, '');

  console.log(`💳 [Pagamento] Aguardando eventos na fila '${FILA_PAGAMENTO}'...`);
  
  channel.prefetch(1);

  // 3. CONSUMO DA FILA
  channel.consume(FILA_PAGAMENTO, async (msg) => {
    if (!msg) return;

    try {
      const evento = JSON.parse(msg.content.toString());
      const { idTransacao, clienteId, quantidade } = evento;

      console.log(`\n💳 [Pagamento] Analisando cobrança para a transação: ${idTransacao}`);

      // 4. A GUARDA DE IDEMPOTÊNCIA (Verificação no Redis)
      // Tenta salvar a chave no Redis com o status "PROCESSANDO"
      // O 'NX' garante que só salva se a chave NÃO existir. O 'EX' define expiração (ex: 24 horas)
      const chaveIdempotencia = `idempotencia:pagamento:${idTransacao}`;
      const lockAdquirido = await redis.set(chaveIdempotencia, 'PROCESSANDO', 'EX', 86400, 'NX');

      if (!lockAdquirido) {
        console.warn(`⚠️ [Pagamento] [DUPLICIDADE DETECTADA] A transação ${idTransacao} já foi ou está a ser processada!`);
        console.log(`➡️ [Pagamento] Descartando mensagem duplicada com segurança.`);
        
        // Dá o ACK para o RabbitMQ retirar a duplicada da fila, sem cobrar o cliente de novo
        channel.ack(msg);
        return;
      }

      // 5. SIMULAÇÃO DO PROCESSAMENTO DE COBRANÇA (Chamada de API Externa)
      console.log(`   > Cobrando o cliente ${clienteId} por ${quantidade} ingresso(s)...`);
      
      setTimeout(async () => {
        console.log(`✅ [Pagamento] Cobrança efetuada com sucesso para: ${idTransacao}`);
        
        // Atualiza o status no Redis para "CONCLUIDO"
        await redis.set(chaveIdempotencia, 'CONCLUIDO', 'EX', 86400);

        // Confirma para o RabbitMQ remover a mensagem original
        channel.ack(msg);
      }, 2000);

    } catch (error: any) {
      console.error(`❌ [Pagamento] Erro ao processar pagamento: ${error.message}`);
      // Em caso de erro técnico real, rejeita e coloca de volta na fila (requeue = true)
      channel.nack(msg, false, true);
    }
  });
}

main().catch(console.error);