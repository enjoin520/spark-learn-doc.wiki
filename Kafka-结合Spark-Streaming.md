#1、实现对象传输
##1.1、编写反序列化对象
<pre><code>
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.Serializable;

import kafka.serializer.Decoder;
import kafka.utils.VerifiableProperties;

import org.apache.log4j.Logger;

public class BeanDecoder<T extends Serializable> implements Decoder<Serializable>
{
  private Logger log = Logger.getLogger(BeanDecoder.class);
  
  public BeanDecoder(){
	  
  }
  //反序列化对象必须实现此构造，否则出现 init 错误
  public BeanDecoder(VerifiableProperties properties) {
	  
  }

  @SuppressWarnings("unchecked")
  @Override
  public T fromBytes(byte[] objBytes)
  {
    ObjectInputStream ois = null;
    try {
      // 反序列化字节数组为对象
      ois = new ObjectInputStream(new ByteArrayInputStream(objBytes));
      Object obj = ois.readObject();
      return (T) obj;
    } catch (Exception e) {
      log.error("kafka反序列化对象发生异常:" + e.getMessage(), e);
    } finally {
      try {
        if (ois != null) {
          ois.close();
        }
      } catch (IOException e) {
        e.printStackTrace();
      }
    }
    return null;
  }
}
</code></pre>
##1.2 编写对象接收job
<pre><code>
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import kafka.serializer.StringDecoder;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.function.Function;
import org.apache.spark.api.java.function.Function2;
import org.apache.spark.api.java.function.PairFunction;
import org.apache.spark.storage.StorageLevel;
import org.apache.spark.streaming.Duration;
import org.apache.spark.streaming.Durations;
import org.apache.spark.streaming.api.java.JavaDStream;
import org.apache.spark.streaming.api.java.JavaPairDStream;
import org.apache.spark.streaming.api.java.JavaPairReceiverInputDStream;
import org.apache.spark.streaming.api.java.JavaStreamingContext;
import org.apache.spark.streaming.kafka.KafkaUtils;

import scala.Tuple2;

import com.ddky.realtime.common.kafka.consumer.BeanDecoder;
import com.ddky.realtime.common.vo.UserActBean;
import com.google.common.base.Optional;

public class UserActAnalysis {
	
	public static void main(String[] args){
		//zk地址
	    String zkQuorum = "192.168.86.22:2181,192.168.86.23:2181,192.168.86.24:2181";
	    //分组名称
	    String group = "test-consumer-group";
	    //主题
	    String topicss = "test";
	    //线程数
	    String numThread = "2";

	    // StreamingExamples.setStreamingLogLevels();
	    SparkConf sparkConf = new SparkConf().setAppName("UserActAnalysis");
	    // Create the context with a 1 second batch size
	    //多久统计一次
	    Duration batchInterval = Durations.seconds(2); 
	    JavaStreamingContext jssc = new JavaStreamingContext(sparkConf, batchInterval);
	    //使用有状态的transformation 必须开启checkpoint
	    //如果在应用程序中用到了updateStateByKey或者reduceByKeyAndWindow，checkpoint目录必需提供用以定期checkpoint RDD。
	    jssc.checkpoint(".");
	    int numThreads = Integer.parseInt(numThread);
	    Map<String, Integer> topicMap = new HashMap<String, Integer>();
	    String[] topics = topicss.split(",");
	    for (String topic : topics) {
	      topicMap.put(topic, numThreads);
	    }
	    Map<String, String> kafkaMaps = new HashMap<String, String>();
	    kafkaMaps.put("group.id", group);
	    kafkaMaps.put("zookeeper.connect", zkQuorum);
	    //接收kafka中序列化对象
	    JavaPairReceiverInputDStream<String, UserActBean> messages = KafkaUtils.createStream(jssc, String.class, UserActBean.class, StringDecoder.class, BeanDecoder.class, kafkaMaps, topicMap, StorageLevel.MEMORY_ONLY());
	    
	    JavaDStream<UserActBean> lines = messages.map(new Function<Tuple2<String, UserActBean>, UserActBean>(){

			@Override
			public UserActBean call(Tuple2<String, UserActBean> v1)
					throws Exception {
				return v1._2();
			}
	    	
	    });
	    
	    JavaPairDStream<UserActBean, Integer> pairs = lines.mapToPair(new PairFunction<UserActBean, UserActBean, Integer>(){

			@Override
			public Tuple2<UserActBean, Integer> call(UserActBean t)
					throws Exception {
				return new Tuple2<>(t, 1);
			}
	    	
	    });
	    
	    Function2<List<Integer>, Optional<Integer>, Optional<Integer>> updateFunction =
		  new Function2<List<Integer>, Optional<Integer>, Optional<Integer>>() {
		    @Override public Optional<Integer> call(List<Integer> values, Optional<Integer> state) {
		      Integer newSum = state.or(0);
		      for(Integer i :values) {
		            newSum += i;
		      }
		      return Optional.of(newSum);
		    }
		  };
		  JavaPairDStream<UserActBean, Integer> counts = pairs.updateStateByKey(updateFunction);
	    
		counts.print();
	    jssc.start();
	    jssc.awaitTermination();
	}
}
</code></pre>