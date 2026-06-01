/* 
Product 
*/
import express from 'express';
import amqp from 'amqplib';
import { v4 as uuidv4 } from 'uuid';

const app = express();
app.use(express.json());

const PORT = 3000;
const RABBITMQ_URL = 'amqp://localhost:5672';
const EXCHANGE_NAME = 'ingressos.v1.compra-solicitada';

async function main() {
  // 1. Conecta ao RabbitMQ
  const connection = await amqp.connect(RABBITMQ_URL);
  const channel = await connection.createChannel();

  // 2. Garante que a Exchange do tipo 'fanout' exista
  // O tipo fanout vai clonar a mensagem para qualquer fila que se conectar a ela
  await channel.assertExchange(EXCHANGE_NAME, 'fanout', { durable: true });

  // 3. Rota HTTP síncrona que recebe o pedido do usuário
  app.post('/comprar', async (req, res) => {
    const { clienteId, showId, setor, quantidade } = req.body;

    // Criando a estrutura do Evento
    const eventoCompra = {
      idTransacao: uuidv4(), // UUID único gerado na origem do evento
      clienteId,
      showId,
      setor,
      quantidade,
      timestamp: new Date().toISOString()
    };

    // 4. Publica o evento na Exchange (Sem especificar fila, o broker gerencia)
    channel.publish(
      EXCHANGE_NAME,
      '', // No fanout, a routing key fica vazia, porque o fanaout encaminha as filas gerais
      Buffer.from(JSON.stringify(eventoCompra)),
      { persistent: true } // Garante que a mensagem seja salva em disco pelo Broker
    );

    console.log(`[Checkout] Evento 'CompraSolicitada' publicado: ${eventoCompra.idTransacao}`);

    // 5. Resposta imediata (Desacoplamento de Tempo)
    return res.status(202).json({
      mensagem: "Sua solicitação de compra foi recebida e está sendo processada!",
      idTransacao: eventoCompra.idTransacao
    });
  });

  app.listen(PORT, () => {
    console.log(`🚀 Checkout Service rodando na porta ${PORT}`);
  });
}

main().catch(console.error);