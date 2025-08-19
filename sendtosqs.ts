import { SendMessageCommand, SQSClient } from "@aws-sdk/client-sqs";

export const sqsClint = new SQSClient({
    region: "us-east-1",
    credentials: {
        accessKeyId: process.env.AWS_ACCESS_KEY_ID!,
        secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY!,
    }
});

export interface Order {
    orderId: string,
    userId: string,
    quantity: number,
    type: "buy" | "sell"
};


export async function sendOrderToQueue(order: Order): Promise<void> {
    try {
        const command = new SendMessageCommand({
            QueueUrl: process.env.SQS_QUEUE_URL!,
            MessageBody: JSON.stringify(order),
            MessageAttributes: {
                "OrderType": {
                    DataType: "String",
                    StringValue: order.type
                }
            }
        });
        await sqsClint.send(command);
        console.log(`Order with orderId: ${order.orderId} has been sent to the queue`);


    } catch (error) {
        console.log(`Error sending order with orderId: ${order.orderId} to the queue`, error);
    }
}


const order: Order = {
    orderId: "111111",
    userId: "abc",
    quantity: 10,
    type: "buy"
};

sendOrderToQueue(order).catch(console.error);