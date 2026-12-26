use f = "fitzroy"

actor Main
  new create(env: Env) => f.Fitzroy.run_receiver(env)
