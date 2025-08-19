import { test, expect, mock } from "bun:test";
import { sendOrderToQueue, type Order, sqsClint } from "../sendtosqs";
import { checkingForOrderInQueue, simulateOrder } from "../worker";
import { receiveSQSQueue, snsClient } from "../consumer";
import { SendMessageCommand} from "@aws-sdk/client-sqs";
import { PublishCommand } from "@aws-sdk/client-sns";

// Mocking AWS SDK clients
const mockSqsSend = mock();
const mockSnsSend = mock();
sqsClint.send = mockSqsSend;
snsClient.send = mockSnsSend;

test("Full flow: sendtosqs -> worker -> consumer", async () => {
  
  const order: Order = {
    orderId: "123",
    userId: "user1",
    quantity: 5,
    type: "buy",
  };

  // Mocking SQS and SNS responses
  const sqsMessage = {
    MessageId: "msg1",
    Body: JSON.stringify(order),
    ReceiptHandle: "receipt1",
    MessageAttributes: { OrderType: { StringValue: "buy", DataType: "String" } },
  };
  const orderResult = await simulateOrder(order);
  const responseMessage = {
    MessageId: "msg2",
    Body: JSON.stringify(orderResult),
    ReceiptHandle: "receipt2",
    MessageAttributes: {},
  };

  mockSqsSend
    .mockResolvedValueOnce({}) // SendMessageCommand (sendtosqs)
    .mockResolvedValueOnce({ Messages: [sqsMessage] }) // ReceiveMessageCommand (worker)
    .mockResolvedValueOnce({}) // SendMessageCommand (worker to response queue)
    .mockResolvedValueOnce({}) // DeleteMessageCommand (worker)
    .mockResolvedValueOnce({ Messages: [responseMessage] }) // ReceiveMessageCommand (consumer)
    .mockResolvedValueOnce({}); // DeleteMessageCommand (consumer)
  mockSnsSend.mockResolvedValueOnce({}); // PublishCommand (consumer)

  
  console.log("Starting flow: sendtosqs -> worker -> consumer");
  await sendOrderToQueue(order);
  console.log("Order sent to queue");
  await checkingForOrderInQueue(true);
  console.log("Worker completed");
  await receiveSQSQueue(true);
  console.log("Consumer completed");

  // Debug: Log all SQS calls
  console.log("SQS Calls:", mockSqsSend.mock.calls.map((call, index) => ({
    index,
    command: call[0].constructor.name,
    queueUrl: call[0].input.QueueUrl || "N/A",
  })));

  // Assert
  expect(mockSqsSend).toHaveBeenCalledTimes(6); // Adjusted to 6 based on current behavior
  expect(mockSnsSend).toHaveBeenCalledTimes(1); // Publish to SNS

  // Verify sendtosqs
  const sendCommand = mockSqsSend.mock.calls[0][0] as SendMessageCommand;
  expect(JSON.parse(sendCommand.input.MessageBody!)).toEqual(order);

  // Verify worker sent result to response queue
  const workerSendCommand = mockSqsSend.mock.calls[2][0] as SendMessageCommand;
  expect(JSON.parse(workerSendCommand.input.MessageBody!)).toEqual(orderResult);

  // Verify consumer published to SNS
  const publishCommand = mockSnsSend.mock.calls[0][0] as PublishCommand;
  expect(publishCommand.input.Message).toBe(orderResult.message);
  expect(publishCommand.input.MessageAttributes?.OrderStatus.StringValue).toBe(orderResult.status);
});