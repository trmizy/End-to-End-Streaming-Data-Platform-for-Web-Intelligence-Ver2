package com.hk2.crypto.ver2;

public final class Ver2MapReduceOnlyRunner {

    private Ver2MapReduceOnlyRunner() {
    }

    public static void main(String[] args) throws Exception {
        String[] forwardedArgs = new String[args.length + 1];
        forwardedArgs[0] = "--no-pg";
        System.arraycopy(args, 0, forwardedArgs, 1, args.length);

        Ver2PipelineRunner.main(forwardedArgs);
    }
}