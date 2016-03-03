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