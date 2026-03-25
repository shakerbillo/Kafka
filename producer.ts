import 'dotenv/config';
import { Kafka, Partitioners, type Producer } from 'kafkajs';

const msg = process.argv[2];

if (!msg) {
	console.error('Usage: npm run producer:send -- <message>');
	process.exit(1);
}

const runKafka = async (): Promise<void> => {
	const kafka = new Kafka({
		clientId: process.env.KAFKA_CLIENT_ID ?? 'my-app',
		brokers: [process.env.KAFKA_BROKER ?? 'localhost:9092'],
	});

	const topicName = process.env.KAFKA_TOPIC ?? 'ballers';
	const producer: Producer = kafka.producer({
		createPartitioner: Partitioners.DefaultPartitioner,
	});
	let connected = false;

	try {
		console.log('Connecting to Kafka...');
		await producer.connect();
		connected = true;
		console.log('Connected to Kafka');
		const result = await producer.send({
			topic: topicName,
			messages: [{ value: msg }],
		});
		console.log(`Message sent successfully: ${JSON.stringify(result)}`);
	} catch (error: unknown) {
		console.error('Error running Kafka:', error);
		process.exitCode = 1;
	} finally {
		if (connected) {
			await producer.disconnect();
		}
		console.log('Kafka operation completed');
	}
};

runKafka().catch((error: unknown) => {
	console.error('Unhandled Kafka error:', error);
	process.exitCode = 1;
});
