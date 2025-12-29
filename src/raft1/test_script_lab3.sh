count=1
# 测试轮数：每轮依次跑 3A + 3B + 3C + 3D
max_attempts=10

# 每个测试需要通过的 Passed 数
goal_3A=3
goal_3B=10
goal_3C=8
goal_3D=7

total_time=0

log_file="/home/run/workspace/6.5840-golabs-2025/raft.log"

while [ $count -le $max_attempts ]; do
    echo "========== 执行第 $count 轮（3A + 3B + 3C + 3D）=========="

    # 记录本轮开始时间
    round_start_time=$(date +%s.%N)

    for test in 3A 3B 3C 3D; do
        # 选择对应 goal
        case $test in
            3A) goal=$goal_3A ;;
            3B) goal=$goal_3B ;;
            3C) goal=$goal_3C ;;
            3D) goal=$goal_3D ;;
        esac

        echo "执行测试 $test ..."

        # 执行测试并输出到日志文件（覆盖同一个 log，便于查看最近一次失败）
        go test -run $test > "$log_file" 2>&1

        # 检查日志中 Passed 数量
        passed_count=$(grep -c "Passed" "$log_file")

        if [ $passed_count -eq $goal ]; then
            echo "测试 $test 通过，找到 $passed_count 个 Passed（goal=$goal）"
        else
            echo "测试 $test 失败，只找到 $passed_count 个 Passed（需要 $goal 个）"
            echo "失败发生在第 $count 轮"
            echo "日志文件：$log_file"
            exit 1
        fi
    done

    # 记录本轮结束时间
    round_end_time=$(date +%s.%N)

    # 计算本轮耗时并累计
    round_elapsed=$(echo "$round_end_time - $round_start_time" | bc -l)
    total_time=$(echo "$total_time + $round_elapsed" | bc -l)

    printf "第 %d 轮总耗时: %.6f 秒（3A+3B+3C+3D）\n\n" $count $round_elapsed

    count=$((count + 1))
done

# 计算平均每轮耗时
average_time=$(echo "scale=6; $total_time / $max_attempts" | bc -l)

echo ""
echo "所有 $max_attempts 轮都成功完成！（每轮=3A+3B+3C+3D）"
echo "总耗时: $(printf "%.6f" $total_time) 秒"
echo "平均每轮耗时: $(printf "%.6f" $average_time) 秒"