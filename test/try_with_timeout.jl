using ConcurrentUtilities, Test

@testset "try_with_timeout" begin
    # test non time out
    @test try_with_timeout(_ -> 1, 1) === 1
    # Observe the timeout in the worker and check its result in the test task.
    observed = Channel{Bool}(1)
    @test_throws TimeoutException try_with_timeout(0.1) do timedout
        put!(observed, timedwait(() -> timedout[], 5) == :ok)
    end
    @test timedwait(() -> isready(observed), 10) == :ok
    @test isready(observed) && take!(observed)
    # test exception
    @test_throws ErrorException try
        try_with_timeout(_ -> error("hey"), 1)
    catch e
        @test e isa CapturedException
        rethrow(e.ex)
    end
    # test return type
    @inferred try_with_timeout(_ -> 1, 1, Int)
    # bad return type
    @test_throws TypeError try
        try_with_timeout(_ -> 1, 1, String)
    catch e
        @test e isa CapturedException
        rethrow(e.ex)
    end

    # try_with_timeout should not migrate the task to a different thread pool
    if isdefined(Base.Threads, :threadpool)
        @test try_with_timeout(_ -> Threads.threadpool(), 1) == Threads.threadpool()
        @test read(`julia -t 1,1 -E 'using ConcurrentUtilities; try_with_timeout(_ -> Threads.threadpool(), 1)'`, String) == ":interactive\n"
        @test read(`julia -t 1,1 -E 'using ConcurrentUtilities; fetch(Threads.@spawn begin try_with_timeout(_ -> Threads.threadpool(), 1) end)'`, String) == ":default\n"
    end

    # Make sure the usage of Timer(f, timeout) constructor doesn't sticky the parent task
    t = Threads.@spawn begin
        try_with_timeout(_ -> sleep(1), 2)
    end
    wait(t)
    @test !t.sticky
end
