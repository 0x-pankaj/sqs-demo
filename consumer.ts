import { DeleteMessageCommand, ReceiveMessageCommand } from "@aws-sdk/client-sqs";
import { sqsClint, type Order } from "./sendtosqs";
import { PublishCommand, SNSClient } from "@aws-sdk/client-sns";


// async function simulateOrder(order: Order): Promise<string> {
//     return `Order with orderId: ${order.orderId} has been sent to the queue`;
// }

export const snsClient = new SNSClient({
    region: "us-east-1",
    credentials: {
        accessKeyId: process.env.AWS_ACCESS_KEY_ID!,
        secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY!,
    }
})


export async function receiveSQSQueue(singleRun: boolean = false): Promise<void> {   
    const maxIteration = singleRun ? 1 : Infinity;
    let iteration = 0;

    while(iteration < maxIteration) {
        try {
        
            const command = new ReceiveMessageCommand({
                QueueUrl: process.env.SQS_QUEUE_URL_RESPONSE!,
                MaxNumberOfMessages: 1,
                MessageAttributeNames: ["All"],
                WaitTimeSeconds: 5,
            });

            const messages =  await sqsClint.send(command);
            console.log(`Message received from the queue`);

            if (messages.Messages && messages.Messages.length > 0) {
                for(const message of messages.Messages) {
                    console.log(`Message ID: ${message.MessageId}`);
                    console.log(`Message body: ${message.Body}`);
                    console.log(`Message attributes: ${message.MessageAttributes}`);



                    const response = JSON.parse(message.Body!);
                    console.log("order response:  ", response);

                    console.log(`Order with orderId: ${response.orderId} has been sent to the queue`);



                    //publishing to sns 
                    const publishCommand = new PublishCommand({
                        TopicArn: process.env.SNS_TOPIC_ARN!,
                        Message: response.message,
                        MessageAttributes: {
                            "OrderStatus": {
                                DataType: "String",
                                StringValue: response.status
                            }
                        }
                    });

                    await snsClient.send(publishCommand);
                    console.log(`Published to sns topic ${response}`);


                    //deleting message from sqs
                    const deleteCommand = new DeleteMessageCommand({
                        QueueUrl: process.env.SQS_QUEUE_URL_RESPONSE!,
                        ReceiptHandle: message.ReceiptHandle,
                    })

                    await sqsClint.send(deleteCommand);
                    // console.log(`Message with orderId: ${order.orderId} has been deleted from the queue`);
                    console.log("message deleted");


                }
            }

    } catch (error) {
        console.log(`Failed to receive message from the queue`, error);
    }

    iteration++;
    }

    
}


if (process.env.NODE_ENV !== "test") {
  receiveSQSQueue().catch(console.error);
}

