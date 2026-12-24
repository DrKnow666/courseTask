# NS2 仿真示例 1 - nam 方式
# 拓扑: n0---n2---n3, n1---n2
# 两个 UDP/CBR 数据流从 n0/n1 到 n3

# 建立一个 ns 对象
set ns [new Simulator]

# 设定第一条数据流在 nam 中用蓝色表示，第二条数据流用红色表示
$ns color 1 Blue
$ns color 2 Red

# 打开跟踪文件 out.nam
set nf [open out.nam w]
$ns namtrace-all $nf

# 定义结束过程
proc finish {} {
    global ns nf
    $ns flush-trace
    close $nf
    exec nam out.nam &
    exit 0
}

# 建立四个节点: n0, n1, n2, n3
set n0 [$ns node]
set n1 [$ns node]
set n2 [$ns node]
set n3 [$ns node]

# 建立节点间的链路 Link, 带宽 1Mbit/s, 时延 10ms, 队列 DropTail
$ns duplex-link $n0 $n2 1Mb 10ms DropTail
$ns duplex-link $n1 $n2 1Mb 10ms DropTail
$ns duplex-link $n2 $n3 1Mb 10ms DropTail

# 设定节点在拓扑图中的位置
$ns duplex-link-op $n0 $n2 orient right-down
$ns duplex-link-op $n1 $n2 orient right-up
$ns duplex-link-op $n2 $n3 orient right

# 设定 nam 中 queue 的位置，便于监测节点 n2 和 n3 之间链路的队列
$ns duplex-link-op $n2 $n3 queuePos 0.5

# 为节点 n0 建立一个 UDP 代理 udp0, flow id 为 1
set udp0 [new Agent/UDP]
$udp0 set class_ 1
$ns attach-agent $n0 $udp0

# 设置 udp0 产生 CBR 流量，每隔 0.005s 发送大小为 500B 的数据包
set cbr0 [new Application/Traffic/CBR]
$cbr0 set packetSize_ 500
$cbr0 set interval_ 0.005
$cbr0 attach-agent $udp0

# 为节点 n1 建立一个 UDP 代理 udp1, flow id 为 2
set udp1 [new Agent/UDP]
$udp1 set class_ 2
$ns attach-agent $n1 $udp1

# 设置 udp1 产生 CBR 流量，每隔 0.005s 发送大小为 500B 的数据包
set cbr1 [new Application/Traffic/CBR]
$cbr1 set packetSize_ 500
$cbr1 set interval_ 0.005
$cbr1 attach-agent $udp1

# 为节点 n3 建立一个 Null 代理 null0, 用以接收流量
set null0 [new Agent/Null]
$ns attach-agent $n3 $null0

# 分别连接流量产生代理和流量接收代理
$ns connect $udp0 $null0
$ns connect $udp1 $null0

# 排程
$ns at 0.5 "$cbr0 start"
$ns at 1.0 "$cbr1 start"
$ns at 4.0 "$cbr1 stop"
$ns at 4.5 "$cbr0 stop"

# 仿真 5s 后，调用结束过程
$ns at 5.0 "finish"

# 执行仿真
$ns run
