count=1
# 测试轮数：每轮依次跑 4A + 4B + 4C
max_attempts=20

# 每个测试需要通过的 Passed 数
goal_4A=7
goal_4B=15
goal_4C=9

total_time=0

log_file="./lab4.log"

while [ $count -le $max_attempts ]; do
    echo "========== 执行第 $count 轮（4A + 4B + 4C）=========="

    # 记录本轮开始时间
    round_start_time=$(date +%s.%N)

    for test in 4A 4B 4C; do
        # 选择对应 goal
        case $test in
            4A) goal=$goal_4A ;;
            4B) goal=$goal_4B ;;
            4C) goal=$goal_4C ;;
        esac

        echo "执行测试 $test ..."

        # 执行测试并输出到日志文件（覆盖同一个 log，便于查看最近一次失败）
        if [ "$test" = "4A" ]; then
            # 4A 的测试用例在 rsm 包内，且不输出 Passed 计数，按退出码判断
            if go test "./rsm" -run "$test" -count=1 > "$log_file" 2>&1; then
                if grep -q "no tests to run" "$log_file"; then
                    echo "测试 $test 失败（rsm 包：未匹配到测试用例）"
                    echo "失败发生在第 $count 轮"
                    echo "日志文件：$log_file"
                    exit 1
                fi
                echo "测试 $test 通过（rsm 包）"
            else
                echo "测试 $test 失败（rsm 包）"
                echo "失败发生在第 $count 轮"
                echo "日志文件：$log_file"
                exit 1
            fi
        else
            if go test -run "$test" > "$log_file" 2>&1; then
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
            else
                echo "测试 $test 失败（go test 返回非 0）"
                echo "失败发生在第 $count 轮"
                echo "日志文件：$log_file"
                exit 1
            fi
        fi
    done

    # 记录本轮结束时间
    round_end_time=$(date +%s.%N)

    # 计算本轮耗时并累计
    round_elapsed=$(echo "$round_end_time - $round_start_time" | bc -l)
    total_time=$(echo "$total_time + $round_elapsed" | bc -l)

    printf "第 %d 轮总耗时: %.6f 秒（4A+4B+4C）\n\n" $count $round_elapsed

    count=$((count + 1))
done

# 计算平均每轮耗时
average_time=$(echo "scale=6; $total_time / $max_attempts" | bc -l)

echo ""
echo "所有 $max_attempts 轮都成功完成！（每轮=4A+4B+4C）"
echo "总耗时: $(printf "%.6f" $total_time) 秒"
echo "平均每轮耗时: $(printf "%.6f" $average_time) 秒"
