# NS2 仿真示例 2 - Xgraph 方式
# 拓扑: n0---n3---n4, n1---n3, n2---n3
# 三个 UDP/Exponential 数据流从 n0/n1/n2 到 n4

# 建立一个 ns 对象
set ns [new Simulator]

# 打开输出文件
set f0 [open out0.tr w]
set f1 [open out1.tr w]
set f2 [open out2.tr w]

# for 循环，建立 n0~n4 5 个节点
for {set i 0} {$i<5} {incr i} {
    set n($i) [$ns node]
}

# 建立链路 Link，带宽 1Mb，时延 100ms，队列 DropTail
$ns duplex-link $n(0) $n(3) 1Mb 100ms DropTail
$ns duplex-link $n(1) $n(3) 1Mb 100ms DropTail
$ns duplex-link $n(2) $n(3) 1Mb 100ms DropTail
$ns duplex-link $n(3) $n(4) 1Mb 100ms DropTail

# 定义结束过程
proc finish {} {
    global f0 f1 f2
    close $f0
    close $f1
    close $f2
    # 调用 Xgraph 显示仿真结果
    exec xgraph out0.tr out1.tr out2.tr -geometry 800x400 &
    exit 0
}

# 定义过程，为节点 node 和流量接收代理 sink 建立 UDP 连接，产生 Expo 流量
proc attach-expoo-traffic { node sink size burst idle rate } {
    set ns [Simulator instance]
    # 为节点 node 建立一个 UDP 代理 source
    set source [new Agent/UDP]
    $ns attach-agent $node $source
    # 产生 Expo 流量
    set traffic [new Application/Traffic/Exponential]
    # 设置 Expo 流量的参数
    $traffic set packetSize_ $size
    $traffic set burst_time_ $burst
    $traffic set idle_time_ $idle
    $traffic set rate_ $rate
    $traffic attach-agent $source
    # 连接流量产生代理 source 和流量接收代理 sink
    $ns connect $source $sink
    return $traffic
}

# 定义记录过程，周期性地记录 3 个流量接收代理所接收的数据流带宽
proc record {} {
    global sink0 sink1 sink2 f0 f1 f2
    set ns [Simulator instance]
    # 定义调用周期
    set time 0.5
    # 获取代理已接收的字节数
    set bw0 [$sink0 set bytes_]
    set bw1 [$sink1 set bytes_]
    set bw2 [$sink2 set bytes_]
    # 获取当前时间
    set now [$ns now]
    # 计算带宽 (单位: Mbit/s)，并将结果写入文件
    puts $f0 "$now [expr $bw0/$time*8/1000000]"
    puts $f1 "$now [expr $bw1/$time*8/1000000]"
    puts $f2 "$now [expr $bw2/$time*8/1000000]"
    # 重置接收代理中变量 bytes_ 的值
    $sink0 set bytes_ 0
    $sink1 set bytes_ 0
    $sink2 set bytes_ 0
    # 重新排程
    $ns at [expr $now+$time] "record"
}

# 为节点 n4 建立 3 个流量接收代理 sink0, sink1, sink2
set sink0 [new Agent/LossMonitor]
set sink1 [new Agent/LossMonitor]
set sink2 [new Agent/LossMonitor]
$ns attach-agent $n(4) $sink0
$ns attach-agent $n(4) $sink1
$ns attach-agent $n(4) $sink2

# 调用 attach-expoo-traffic 过程，建立 UDP 连接并设置 Expo 流量
set source0 [attach-expoo-traffic $n(0) $sink0 200 2s 1s 100k]
set source1 [attach-expoo-traffic $n(1) $sink1 200 2s 1s 200k]
set source2 [attach-expoo-traffic $n(2) $sink2 200 2s 1s 300k]

# 排程
$ns at 0.0 "record"
$ns at 10.0 "$source0 start"
$ns at 10.0 "$source1 start"
$ns at 10.0 "$source2 start"
$ns at 50.0 "$source0 stop"
$ns at 50.0 "$source1 stop"
$ns at 50.0 "$source2 stop"
$ns at 60.0 "finish"

# 执行仿真
$ns run
