# AKKA

## AKKA 是什么

官方解释:

Akka 是一个用 Scala 编写的库，用于在 JVM 平台上简化编写具有可容错的、高可伸缩性的 Java 和 Scala 的 Actor 模型应用，其同时提供了Java 和 Scala 的开发接口。Akka 允许我们专注于满足业务需求，而不是编写初级代码。在 Akka 中，Actor 之间通信的唯一机制就是消息传递。Akka 对 Actor 模型的使用提供了一个抽象级别，使得编写正确的并发、并行和分布式系统更加容易。Actor 模型贯穿了整个 Akka 库，为我们提供了一致的理解和使用它们的方法。

个人理解:

akka 本质上就是对异步通信模型的一种封装, 屏蔽了端口监听，数据序列化，线程模型一系列比较底层的东西,然后把传统的回调的方式，抽象到了tell，receive两类方法里,然后定义了一个actor模型给线程调度，
这玩意儿个人感觉太抽象了，本质上就是一个对象+一个消息队列


参考资料
[并发之痛 Thread，Goroutine，Actor](https://jolestar.com/parallel-programming-model-thread-goroutine-actor/)


演示demo（本地)

模拟一次sender和receiver发送消息并响应的过程

receiver
```JAVA
package com.akka.learn;

import akka.actor.AbstractActor;
import akka.japi.pf.ReceiveBuilder;

public class Receiver  extends AbstractActor {
    @Override
    public Receive createReceive() {
        ReceiveBuilder rb = new ReceiveBuilder().match(Hello.class,this::helloHandler);
        return rb.build();
    }


    public void helloHandler(Hello msg){
        System.out.println("receive hello message,from "+getSender());
        getContext().getSender().tell(new HelloResponse(),self());

        System.out.println("send hello response message,to "+getSender());
    }
}
```

sender
```JAVA

package com.akka.learn;

import akka.actor.AbstractActor;
import akka.actor.ActorRef;
import akka.japi.pf.ReceiveBuilder;

public class Sender extends AbstractActor {

    private ActorRef receiver;

    public Sender(ActorRef receiver){
        this.receiver = receiver;
    }
    @Override
    public Receive createReceive() {
        ReceiveBuilder rb = new ReceiveBuilder()
                .match(HelloResponse.class,this::helloResponseHandler)
                .match(Start.class,this::startHandler);
        return rb.build();
    }


    public void helloResponseHandler(HelloResponse msg){

        System.out.println("receive hello response message,from "+getSender());

    }


    public void startHandler(Start msg){
        System.out.println("receive start message,from "+getSender());
        receiver.tell(new Hello(),self());

        System.out.println("send hello message,to "+receiver);

    }
}


```

多种消息类型

```JAVA
package com.akka.learn;

public class Hello {
}
```

```JAVA
package com.akka.learn;

public class HelloResponse {
}

```

```JAVA
package com.akka.learn;

public class Start {
}
```

```JAVA
package com.akka.learn;

import akka.actor.ActorRef;
import akka.actor.ActorSystem;
import akka.actor.Props;

public class App {


    public static void main(String[] args) {
        ActorSystem system = ActorSystem.create();


        ActorRef receiver = system.actorOf(Props.create(Receiver.class),"receiver");


        ActorRef sender = system.actorOf(Props.create(Sender.class,()->new Sender(receiver)),"sender");



        sender.tell(new Start(),ActorRef.noSender());




    }
}
```

```
输入结果
receive start message,from Actor[akka://default/deadLetters]
send hello message,to Actor[akka://default/user/receiver#1005800690]
receive hello message,from Actor[akka://default/user/sender#13585167]
send hello response message,to Actor[akka://default/user/sender#13585167]
receive hello response message,from Actor[akka://default/user/receiver#1005800690]
```

以下是remote模式下的调用，最核心的一点是两个actor 都必须是remote模式，也就是以下配置文件都需要加载

client.conf

```ini

akka {
  actor {
    # provider=remote is possible, but prefer cluster
    provider = cluster
    allow-java-serialization=on
  }
  remote {
    artery {
      transport = tcp # See Selecting a transport below
      canonical.hostname = "127.0.0.1"
      canonical.port = 2553
    }
  }
  cluster {
    downing-provider-class = "akka.cluster.sbr.SplitBrainResolverProvider"
  }
}
```

remote.conf

```ini
akka {
  actor {
    # provider=remote is possible, but prefer cluster
    provider = cluster
    allow-java-serialization=on
  }
  remote {
    artery {
      transport = tcp # See Selecting a transport below
      canonical.hostname = "127.0.0.1"
      canonical.port = 2552
    }
  }
  cluster {
    downing-provider-class = "akka.cluster.sbr.SplitBrainResolverProvider"
  }
}
```

Server.java
```JAVA
package com.akka.learn;

import akka.actor.ActorRef;
import akka.actor.ActorSelection;
import akka.actor.ActorSystem;
import akka.actor.Props;
import com.typesafe.config.ConfigFactory;

public class Server {

    public static void main(String[] args) throws InterruptedException {
        ActorSystem actorSystem = ActorSystem.create("sys", ConfigFactory.load("remote.conf"));
        //注册actor对象，并给actor起个名字，这里叫server，其它名字也可以，但在客户端访问的时候要和这里起的名字保持一致，否则数据时传输不过来的。
        ActorRef server = actorSystem.actorOf(Props.create(Receiver.class),"server");

    }
}
```
Client.java
```JAVA
package com.akka.learn;

import akka.actor.ActorRef;
import akka.actor.ActorSelection;
import akka.actor.ActorSystem;
import akka.actor.Props;
import akka.util.Timeout;
import com.typesafe.config.ConfigFactory;
import scala.concurrent.Await;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class Client {

    public static void main(String[] args) throws InterruptedException, TimeoutException {
        ActorSystem actorSystem = ActorSystem.create("sys", ConfigFactory.load("client.conf"));

        ActorSelection selection = actorSystem.actorSelection("akka://sys@127.0.0.1:2552/user/server");


        Timeout timeout = new Timeout(1000, TimeUnit.MILLISECONDS);

        ActorRef server = (ActorRef) Await.result(selection.resolveOne(timeout), timeout.duration());
        ActorRef sender = actorSystem.actorOf(Props.create(Sender.class, () -> new Sender(server)), "sender");
//
        sender.tell(new Start(), ActorRef.noSender());

//        actorSystem.terminate();

    }
}

```


[akka官网](https://doc.akka.io/docs/akka/current/remoting.html#types-of-remote-interaction)


[Flink的akka的]