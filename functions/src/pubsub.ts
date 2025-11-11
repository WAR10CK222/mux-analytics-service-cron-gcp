import { onMessagePublished } from "firebase-functions/v2/pubsub";
import { PubSub } from '@google-cloud/pubsub';
import { logger } from "firebase-functions";

const topicName = "sampleTopic";

exports.listenToPubsub = onMessagePublished(topicName, (event) => {
    logger.log(`Received message: ${event.data.message}`);
})

const pubSubClient = new PubSub();

const publishMessage = async (topicName: string, data: any) => {
    const [Topic, TopicMetadata] = await pubSubClient.topic(topicName).get({ autoCreate: true });
    logger.info(`Publishing message to topic: ${topicName}`);
    await Topic.publishMessage({ data: data });
    logger.debug(`Message published to topic: ${topicName}`);
}

// publishMessage(topicName, Buffer.from(JSON.stringify({ message: "Hello World" }), 'utf8'));