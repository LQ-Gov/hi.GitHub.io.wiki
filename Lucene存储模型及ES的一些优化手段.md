

lucene的倒排索引由两部分组成,一个是term directory,一个是

要理解倒排索引的概念，要对比正排索引
正排索引是 文档->词,而倒排则是词->文档

倒排索引的概念，可以理解成一个`Map<term,List<Document>>`,这个 Map 的 key是分词后的词(term),value是其关联的所有document

value部分我们称其为Postings List（记录表）
它不仅包含文档的id，还包含以下信息,并被拆分为三个文件存储：
.doc后缀文件：记录 Postings 的 docId 信息和 Term 的词频

.pos后缀文件：记录位置信息
1.文档 id（DocId, Document Id），包含单词的所有文档唯一 id，用于去正排索引中查询原始数据（.doc文件存储）
2.词频（TF，Term Frequency），记录 Term 在每篇文档中出现的次数，用于后续相关性算分（.doc文件存储）
3.位置（Position），记录 Term 在每篇文档中的分词位置（多个），用于做词语搜索（Phrase Query），（.pay文件存储)
4.偏移（Offset），记录 Term 在每篇文档的开始和结束位置，用于高亮显示等。(.pos文件存储)

[doc文件的存储结构](https://www.amazingkoala.com.cn/Lucene/suoyinwenjian/2019/0324/42.html)

Term Dictionary 实现

term dictionary 由两部分组件,.tim文件和.tip文件

.tim文件存储的是term，以及term和postings list之间的关联
.tip 可以认为是term dictionary的

.tip文件保存的是term Index,它是一个[FST数据结构](https://www.shenyanchao.cn/blog/2018/12/04/lucene-fst/),该部分在lucene运行时，会全部加载到内存,它主要时用于定位一个term在文件中的位置,根据tim文件的分块规则，可以简单的认为它时所有block块的一个一级索引,用于快速定位到要搜索的term属于tim block,然后加载以后再进行二次搜索

tim文件保存的Term Dictionary,保存的是term和postings之间的关联关系,tim是以block为单位进行划分的，每个block是具有相同前缀的一组term的后缀，举个例子，有下列一组terms:\[ab1,ab2,ab3,ac1,ad2],这里我们假设相同前缀词超过2则就会生成一个term(默认是25,详见\:DEFAULT\_MIN\_BLOCK\_SIZE),那么ab\*就会生成\[1,2,3] 这样一个block，而以a\*开头的同样有\[b,c,d],那么就会生成一个新的block

tip和tim参考资料[Lucene 4.X 倒排索引原理与实现: (3) Term Dictionary和Index文件 (FST详细解析)](https://www.cnblogs.com/forfuture1978/p/3945755.html)，文章排版一般，需细读


.doc文件保存的是每个term对应的document id列表，及词频,具体可看[Lucene 倒排索引原理](https://zhuanlan.zhihu.com/p/395787179)
### ES一些特性的原理:

index\_prefixes:利用该特性会加速前缀查询(prefix),而且是大大的加速,但这个特性并不是lucene支持的，而是elasticserach层做的支持，其原理是，隐式的生成一个名为\[file\_name].prefix的field，然后采用Edge-NGram进行分词(详见`org.elasticsearch.index.mapper.PrefixWrappedAnalyzer#wrapComponents`),该分词方法会进行如下分词,例\:abc,分词\[a,ab,abc],最大和最小长度受限于minChars和maxChars




### ES优化经验:
shard数量优化
通过number_of_shards属性配置
elasticsearch作为一个分布式的存储引擎,shard是其做分布式存储的一个基本单位,不同的shard会分布到不同的data node上去,而在默认情况下,每一个搜索，协调节点都会在所有的shard上同时进行这次搜索，所以shard的数量,可以认为是并行度,同时因为在数据量不变情况，shard数量越多,则单个shard的数据量越少，搜索速度也越快

但shard的数量也不是越大越好,需要根据data.node的数量来决定，因为当单个节点上的shard过多时，会出现并发查询数过多，进而导致CPU的急剧上升

shard还有一种优化方式,可提高并发量,就是通过自定义插件或routing的的方式,将数据分配到指定的shard上去，然后在查询时通过指定shard的方式，去固定的shard上进行查询,这样就不用全shard查询，进而减小了集群资源的占用而提高并发数，不过这种的一个问题时，要注意热点shard,以及数据量分布不均的问题，例如在商家检索场景下,如果按城市来进行shard划分，那么北京所在的shard的搜索量必然时大于其他三线城市的shard,那么在高峰期，就有可能导致北京shard过热进而可能导致系统崩溃


前缀搜索优化:
在搜索场景下，有相当一部分分是属于前缀搜索，例如 海底捞火锅店, 我们可能会搜索"海","海底"就期望搜索到这个店，那么我们可以采用上述的index_prefixes特性，把所有的前缀都分成term，这是一种空间换时间的方法,而且比较好用




查询截断:
查询时有个terminate_after属性，表明每个shard查询到多少的匹配的结果就不往下查询了，默认不限制，但一般搜索并不需要全部的数据，而仅需要靠前的部分数据，合理的设置这个字段，则可以减少耗时，不过它由于会在每个shard上都会进行截断，所以可能会使查询结果失真，例如 terminate_after=5，如果shard1的第6个document的相关度>shard2的第一个document的相关度，那么最终返回10个document,却没有反应出真实的相关度

解决的办法有两种，一种是使得terminate_after>最终要查询的条数，二就是使用预排序

预排序:
默认情况下，segment中文档按照自增Id排序（写入时Lucene会分配一个Id），查询时根据文档Id顺序遍历，查找所有满足条件的文档。
查找top k文档时，默认需要遍历所有文档才可以找到所有的相关文档，但当配置了索引排序后，如果检索排序与索引排序一致，则每个分片上只需要检索前k个文档即可，这样便可以提前结束查询，减少计算和性能损耗。配合上面的terminate_after能提升一部分查询性能

segement优化

lucene在每次reflush,flush之后，都会生成新的segement,同时也会对旧的segement进行合并，而查询时会对所有的segement都扫描一遍，这样一个读写关系使得会写操作过多会影响读的稳定性，这也是大多的存储引擎所避免不了的,这里大致有以下几个优化方向

1.关闭自动segement merge,采用在空闲时间手动merge的方式
,因为段合并过程会占用比较多的资源, 这里注意**手动触发的段合并，需要的可用磁盘空间，至少是当前执行段合并索引的一倍以上**
拓展资料:
[elasticsearch 段合并 带来的惊心动魄的生产事故 用生产集群数据的截图 带你重新认识段合并](https://blog.csdn.net/qq_18603599/article/details/81839260)

[ES7.9.1段合并原理详解](https://kkewwei.github.io/elasticsearch_learning/2019/10/17/ES%E6%AE%B5%E5%90%88%E5%B9%B6%E6%BA%90%E7%A0%81%E5%88%86%E6%9E%90/)

[segment merge对写入性能的影响](https://elkguide.elasticsearch.cn/elasticsearch/principle/indexing-performance.html)


2.上述方法相对治标不治本，治本的方法最好是减少写flush操作,
这就上升的架构层面了，根据对数据时效性的要求不同,可依次采取以下方法

a).增加reflush的间隔,默认是1s，但这会引发的一个问题是，在多副本的情况下，会使得查询无法保持一致性，原因是，各个副本的reflush时间不一致，而每次查询不定分配到哪个副本，所以有可能有的副本还是旧数据
b).通过滚动索引的方式来更新索引，即索引以index-yyyyMMdd 这样来滚动，由业务层来控制查哪个索引，这样还有一个额外的好处是，如果新数据由问题，可直接回滚数据


3.另外有另一个方法是，单独建立一个动态更新集群，即全量数据存储在一个静态集群中，不再变化，而在此期间的所有写操作则写入到动态集群中，在查询时在两个集群用相同的dsl进行查询，然后业务层对结果进行合并，由于动态集群存储的数据量小的多，所以影响相对会低一些


cache的优化:
ES的缓存分两种:
Shard Request Cache:该缓存采用 LRU 机制，缓存的 key 是整个客户端请求，缓存内容为单个分片的查询结果。如果一个客户端请求被数据节点缓存了，下次查询的时候可以直接从缓存获取，无需对分片进行查询

Node Query Cache:缓存的是某个 filter 子查询语句，在一个 segment 上的查询结果,这是Lucene 层面实现的

使用 range 查询时传入的数值范围精度问题，如果传入的是秒级的时间单位，那么子查询被缓存后只能在1秒内被命中，因为范围值变化对缓存来说是一个新的 Query。特别是被缓存的结果集巨大时，构建缓存花费很多时间，而在之后又很快不再访问。所以在 range 查询时指定粗一些的粒度有利于缓存命中，例如时间范围查询中使用 now/h，使用小时级别的单位，可以让缓存在1小时内都可能被访问到。