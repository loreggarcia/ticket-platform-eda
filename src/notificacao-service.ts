import amqp from 'amqplib';

const RABBITMQ_URL = 'amqp://localhost:5672';
const EXCHANGE_ORIGEM = 'ingressos.v1.compra-solicitada';
const FILA_NOTIFICACAO = 'ingressos.v1.notificacao-envio';

async function main() {
  const connection = await amqp.connect(RABBITMQ_URL);
  const channel = await connection.createChannel();

  // 1. DECLARAÇÃO DA FILA DE NOTIFICAÇÃO
  await channel.assertQueue(FILA_NOTIFICACAO, { durable: true });

  // 2. O BINDING (Ligando a fila à Exchange Fan-out principal)
  await channel.bindQueue(FILA_NOTIFICACAO, EXCHANGE_ORIGEM, '');

  console.log(`✉️ [Notificação] Aguardando eventos na fila '${FILA_NOTIFICACAO}'...`);

  channel.prefetch(1);

  // 3. CONSUMO DA FILA
  channel.consume(FILA_NOTIFICACAO, (msg) => {
    if (!msg) return;

    try {
      const evento = JSON.parse(msg.content.toString());
      const { idTransacao, clienteId, showId } = evento;

      console.log(`\n✉️ [Notificação] Preparando e-mail para o cliente: ${clienteId}`);

      // Simulação do processamento de envio de e-mail (integração externa como Mailgun/SES)
      console.log(`   > [Consistência Eventual] Enquanto o pagamento e o estoque processam em paralelo...`);
      
      setTimeout(() => {
        console.log(`📧 [Notificação] E-mail enviado! "Olá ${clienteId}, seu pedido ${idTransacao} para o show '${showId}' foi recebido!"`);
        
        // Confirma o processamento para o RabbitMQ remover a mensagem da fila
        channel.ack(msg);
      }, 1000);

    } catch (error: any) {
      console.error(`❌ [Notificação] Erro ao enviar e-mail: ${error.message}`);
      // Rejeita e recoloca na fila para tentar novamente mais tarde
      channel.nack(msg, false, true);
    }
  });
}

main().catch(console.error);