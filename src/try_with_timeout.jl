"""
    TimeoutException

Thrown from `try_with_timeout` when the timeout is reached.
"""
struct TimeoutException <: Exception
    timeout::Float64
end

function Base.showerror(io::IO, te::TimeoutException)
    print(io, "TimeoutException: try_with_timeout timed out after $(te.timeout) seconds")
end

"""
    TimedOut

A flag passed to the callback by [`try_with_timeout`](@ref).
Read `timedout[]` inside the callback to check whether the timeout has fired.
"""
struct TimedOut{T}
    ch::Channel{T}
end

Base.getindex(x::TimedOut) = !isopen(x.ch)

"""
    try_with_timeout(f, timeout, T=Any) -> T

Run `f(timedout)` in a new task and wait up to `timeout` seconds for its
result. If the timeout fires first, the caller gets a [`TimeoutException`](@ref).
The task can keep running. Check `timedout[]` between units of work to stop
early, and use `finally` for cleanup.

The timer needs a chance to run. If the task does CPU-intensive work in a
loop, call `yield()` periodically, especially on a single thread.

If `f` throws before the timeout, the caller gets a `CapturedException`
containing the original exception in `.ex` and its backtrace. The optional
return type `T` helps inference. The result must already be an instance of
`T`, or the caller gets a `CapturedException` wrapping a `TypeError`.

# Examples

```julia
using ConcurrentUtilities

try_with_timeout(_ -> 42, 1, Int)  # returns 42

# Wait for a result without leaving a polling task running after timeout.
function wait_for_result(result, seconds)
    try_with_timeout(seconds) do timedout
        while !isready(result)
            timedout[] && return
            sleep(0.01)
        end
        return fetch(result)
    end
end

result = Channel{Int}(1)
put!(result, 42)
wait_for_result(result, 1)  # returns 42
```
"""
function try_with_timeout(f, timeout, ::Type{T}=Any) where {T}
    ch = Channel{T}(0)
    timer = Timer(timeout)
    @samethreadpool_spawn begin
        _ch = $ch
        try
            wait($timer)
            !isready(_ch) && close(_ch, TimeoutException($timeout))
        catch e
            e isa EOFError || close(_ch, CapturedException(e, catch_backtrace()))
        end
    end
    @samethreadpool_spawn begin
        _ch = $ch
        x = TimedOut(_ch)
        try
            put!(_ch, $(f)(x)::T)
        catch e
            close(_ch, CapturedException(e, catch_backtrace()))
        finally
            close($timer)
        end
    end
    return take!(ch)
end
