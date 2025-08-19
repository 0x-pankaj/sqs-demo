import { DeleteMessageCommand, ReceiveMessageCommand, SendMessageCommand } from "@aws-sdk/client-sqs";
import { sqsClint, type Order } from "./sendtosqs";

export interface OrderResult {
  orderId: string;
  status: "EXECUTED" | "FAILED";
  message: string;
}


export async function simulateOrder(order: Order): Promise<OrderResult> {
    await new Promise(resolve => setTimeout(resolve, 1));
    const success = order.quantity>0;

    return {
        orderId: order.orderId,
        status: success ? "EXECUTED" : "FAILED",
        message: success ? "Order executed successfully" : "Order failed"
    }
}




export async function checkingForOrderInQueue(singleRun: boolean = false): Promise<void> {
    const maxIteration = singleRun ? 1 : Infinity;
    let iteration = 0;
    while(iteration < maxIteration) {
        try {
            
            const command = new ReceiveMessageCommand({
                QueueUrl: process.env.SQS_QUEUE_URL!,
                MaxNumberOfMessages: 1,
                MessageAttributeNames: ['All'],
                WaitTimeSeconds: 5
            });

            const response = await sqsClint.send(command);

             if (!response || !response.Messages) {
        console.log("No messages received from the queue");
        continue; // Skip to next iteration if no messages
      }


            if(response.Messages && response.Messages.length > 0) {
                for (const message of response.Messages) {
                    console.log(`Message ID: ${message.MessageId}`);
                    console.log(`Message body: ${message.Body}`);
                    console.log(`Message attributes: ${message.MessageAttributes}`);

                    const order = JSON.parse(message.Body!);
                    console.log(`Order with orderId: ${order.orderId} has been sent to the queue`);

                    const result = await simulateOrder(order);


                    //sending to sqs
                    const commandtoSns = new SendMessageCommand({
                        MessageBody: JSON.stringify(result),
                        QueueUrl: process.env.SQS_QUEUE_URL_RESPONSE!
                    });

                    await sqsClint.send(commandtoSns);
                    console.log(`Order with orderId: ${order.orderId} has been sent to the queue from worker`);


                    const command = new DeleteMessageCommand({
                        QueueUrl: process.env.SQS_QUEUE_URL!,
                        ReceiptHandle: message.ReceiptHandle!
                    });
                    await sqsClint.send(command);
                    console.log(`Order with orderId: ${order.orderId} has been deleted from the queue`);
                }   
            }
        } catch (error) {
            console.log(`Failed to check for order in queue`, error);
        }
        iteration++;
    }
}


// Only run if not in test mode
if (process.env.NODE_ENV !== "test") {
  checkingForOrderInQueue().catch(console.error);
}

// checkingForOrderInQueue().catch(console.error);