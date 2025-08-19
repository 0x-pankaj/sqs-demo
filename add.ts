import { SNSClient, SubscribeCommand } from "@aws-sdk/client-sns";


const snsClient = new SNSClient({
    region: "us-east-1",
    credentials: {
        accessKeyId: process.env.AWS_ACCESS_KEY_ID!,
        secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY!,
    }
})


export interface User {
  userId: string;
  email?: string;
  phoneNumber?: string; 
}


export async function subscribeToTopic(user: User) {
    try {
        if(user.email) {
            const emailCommand = new SubscribeCommand({
                TopicArn: process.env.SNS_TOPIC_ARN!,
                Protocol: "email",
                Endpoint: user.email,
            });

            await snsClient.send(emailCommand);
            console.log(`User ${user.userId} subscribed to topic via email`);




        }

        if(user.phoneNumber) {
            const phoneCommand = new SubscribeCommand({
                TopicArn: process.env.SNS_TOPIC_ARN!,
                Protocol: "sms",
                Endpoint: user.phoneNumber,
            });

            await snsClient.send(phoneCommand);
            console.log(`User ${user.userId} subscribed to topic via phone`);
        }

    } catch (error) {    
        console.log(`Error subscribing user ${user.userId} to topic`, error);
        
    }
}


const user: User = {
    userId: "pankaj",
    email: "0xpankaj@gmail.com",
    // phoneNumber: "+919229111111",
};

subscribeToTopic(user).catch(console.error);