```scala
## Port to use for the block manager when a more specific setting is not provided.
spark.blockManager.port=0
# spark.blacklist.enabled true
spark.blacklist.timeout 1h
spark.blacklist.task.maxTaskAttemptsPerExecutor 1
spark.blacklist.task.maxTaskAttemptsPerNode 3
spark.blacklist.stage.maxFailedTasksPerExecutor 10
spark.blacklist.stage.maxFailedExecutorsPerNode 10
spark.blacklist.application.maxFailedTasksPerExecutor 10
spark.blacklist.application.maxFailedExecutorsPerNode 10
spark.blacklist.application.fetchFailure.enabled true
spark.blacklist.killBlacklistedExecutors true

spark.cleaner.periodicGC.interval 5min

spark.driver.extraJavaOptions -XX:+PrintFlagsFinal -XX:+UnlockDiagnosticVMOptions -XX:ParGCCardsPerStrideChunk=4096 -XX:+UseParNewGC -XX:+UseConcMarkSweepGC -XX:+CMSConcurrentMTEnabled -XX:CMSInitiatingOccupancyFraction=70 -XX:+UseCMSInitiatingOccupancyOnly -XX:+CMSClassUnloadingEnabled -XX:+CMSParallelRemarkEnabled -XX:+UseCondCardMark -XX:PermSize=1024m -XX:MaxPermSize=1024m -XX:MaxDirectMemorySize=8192m  -XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=./logs -XX:OnOutOfMemoryError="kill -9 %p" -verbose:gc -XX:+PrintGCDetails -XX:+PrintGCDateStamps -XX:+PrintTenuringDistribution -Xloggc:./logs/kyuubi-server-gc-%t.log -XX:+UseGCLogFileRotation -XX:NumberOfGCLogFiles=50 -XX:GCLogFileSize=5M  -XX:NewRatio=3 -Dio.netty.noPreferDirect=true -Dio.netty.recycler.maxCapacity=0

spark.driver.extraJavaOptions -XX:+PrintFlagsFinal -XX:+UnlockDiagnosticVMOptions -XX:ParGCCardsPerStrideChunk=4096 -XX:+UseParNewGC -XX:+UseConcMarkSweepGC -XX:+CMSConcurrentMTEnabled -XX:CMSInitiatingOccupancyFraction=70 -XX:+UseCMSInitiatingOccupancyOnly -XX:+CMSClassUnloadingEnabled -XX:+CMSParallelRemarkEnabled -XX:+UseCondCardMark -XX:PermSize=1024m -XX:MaxPermSize=1024m -XX:MaxDirectMemorySize=8192m  -XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=./logs -XX:OnOutOfMemoryError="kill -9 %p" -verbose:gc -XX:+PrintGCDetails -XX:+PrintGCDateStamps -XX:+PrintTenuringDistribution -Xloggc:./logs/kyuubi-server-gc-%t.log -XX:+UseGCLogFileRotation -XX:NumberOfGCLogFiles=50 -XX:GCLogFileSize=5M  -XX:NewRatio=3 -Dio.netty.noPreferDirect=true -Dio.netty.recycler.maxCapacity=0 -Dio.netty.noUnsafe=true -XX:MetaspaceSize=512m

spark.driver.maxResultSize 5g
spark.driver.memory 64g
spark.dynamicAllocation.enabled true
spark.dynamicAllocation.executorIdleTimeout 120s
spark.dynamicAllocation.initialExecutors 1
spark.dynamicAllocation.maxExecutors 400
spark.dynamicAllocation.minExecutors 1
spark.eventLog.compress false
spark.eventLog.dir hdfs://hz-cluster7/spark2-history
spark.eventLog.enabled false
spark.executor.cores 4
# spark.executor.extraJavaOptions -XX:PermSize=1024m -XX:MaxPermSize=1024m -XX:MaxDirectMemorySize=4096m -verbose:gc -XX:+PrintGCDetails -XX:+PrintGCDateStamps -XX:+PrintTenuringDistribution -Dio.netty.noPreferDirect=true -Dio.netty.recycler.maxCapacity=0
spark.executor.extraJavaOptions -XX:PermSize=1024m -XX:MaxPermSize=1024m -XX:MaxDirectMemorySize=4096m -verbose:gc -XX:+PrintGCDetails -XX:+PrintGCDateStamps -XX:+PrintTenuringDistribution -Dio.netty.noPreferDirect=true -Dio.netty.recycler.maxCapacity=0 -Dio.netty.noUnsafe=true
spark.executor.instances 1
spark.executor.memory 20g
spark.files.ignoreCorruptFiles=true
spark.hadoopRDD.ignoreEmptySplits=true
spark.hadoop.fs.file.impl.disable.cache true
spark.hadoop.fs.hdfs.impl.disable.cache true
spark.hadoop.hadoop.proxyuser.hive.groups *
spark.hadoop.hadoop.proxyuser.hive.hosts *
spark.hadoop.hadoop.security.authentication KERBEROS
spark.hadoop.hive.exec.orc.split.strategy=BI
spark.hadoop.mapreduce.input.fileinputformat.list-status.num-threads=4
spark.hadoop.mapreduce.input.fileinputformat.split.minsize=268435456
spark.kryoserializer.buffer.max 512m
spark.kyuubi.authentication KERBEROS
spark.kyuubi.authorization.enabled true
spark.kyuubi.async.exec.wait.queue.size 500
spark.kyuubi.backend.session.idle.timeout=180min
spark.kyuubi.backend.session.init.timeout=300s
spark.kyuubi.backend.session.wait.other.times=300
spark.kyuubi.frontend.bind.port=10010
spark.kyuubi.ha.enabled true
spark.kyuubi.ha.zk.namespace spark-cluster10
spark.kyuubi.ha.zk.quorum hive5.jd.163.org:12181,hive6.jd.163.org:12181,azkaban9.jd.163.org:12181
# spark.kyuubi.operation.incremental.collect=true
spark.kyuubi.operation.incremental.rdd.partitions.limit=50
spark.kyuubi.operation.incremental.partition.rows=20000
spark.kyuubi.operation.result.limit=50000
# spark.local.dir ./local
spark.local.dir /mnt/dfs/0/kyuubi/local,/mnt/dfs/1/kyuubi/local,/mnt/dfs/2/kyuubi/local,/mnt/dfs/3/kyuubi/local,/mnt/dfs/4/kyuubi/local,/mnt/dfs/5/kyuubi/local
spark.master yarn
spark.network.timeout=600s
# spark.scheduler.allocation.file=
# spark.scheduler.pool=default
spark.rpc.askTimeout=600s
spark.scheduler.mode FAIR
spark.serializer org.apache.spark.serializer.KryoSerializer
spark.shuffle.file.buffer 64k
spark.shuffle.io.maxRetries 10
spark.shuffle.io.preferDirectBufs=false
spark.shuffle.io.retryWait 5s
spark.shuffle.registration.timeout 5000
spark.shuffle.registration.maxAttempts 10
spark.shuffle.service.enabled true
spark.sql.adaptive.enabled false
spark.sql.autoBroadcastJoinThreshold 209715200
spark.sql.broadcastTimeout=600s
spark.sql.crossJoin.enabled=true
spark.sql.files.ignoreCorruptFiles=true
spark.sql.files.ignoreMissingFiles=true
spark.sql.hive.verifyPartitionPath=true
spark.sql.runSQLOnFiles false
spark.sql.shuffle.partitions 4096
spark.sql.statistics.fallBackToHdfs true
spark.sql.warehouse.dir /user/warehouse
spark.submit.deployMode client
# spark.task.maxDirectResultSize=1k
spark.ui.showConsoleProgress=true
spark.yarn.access.namenodes hdfs://hz-cluster7,hdfs://hz-cluster10
spark.yarn.am.cores 2
spark.yarn.am.extraJavaOptions -XX:PermSize=128m -XX:MaxPermSize=128m -verbose:gc -XX:+PrintGCDetails -XX:+PrintGCDateStamps -XX:+PrintTenuringDistribution
spark.yarn.am.memory 2g
spark.yarn.am.memoryOverhead 1024
spark.yarn.am.waitTime 100s
spark.yarn.archive=hdfs://hz-cluster10/user/spark/spark-2.3.2-bin-ne-0.1.0.zip
spark.yarn.executor.memoryOverhead 2048
spark.yarn.historyServer.address spark6.jd.163.org:18081
spark.yarn.keytab /home/hadoop/yarn/conf/hive.keytab
spark.yarn.principal hive/spark5.jd.163.org@HADOOP2.HZ.NETEASE.COM
spark.yarn.queue default
```