import Link from "next/link";

export function HomeLandingPage() {
  return (
    <section className="relative -m-5 min-h-[calc(100vh-68px)] overflow-hidden bg-[#050a13] text-white">
      <div className="pointer-events-none absolute inset-0">
        <div className="absolute inset-0 bg-[radial-gradient(circle_at_16%_28%,rgba(72,112,214,0.42),transparent_40%),radial-gradient(circle_at_52%_8%,rgba(186,70,201,0.32),transparent_36%),radial-gradient(circle_at_84%_38%,rgba(18,40,92,0.45),transparent_46%)]" />
        <div className="absolute inset-0 bg-[linear-gradient(180deg,rgba(7,11,19,0.68)_0%,rgba(5,8,14,0.92)_60%,rgba(4,7,12,1)_100%)]" />
      </div>

      <div className="relative mx-auto flex min-h-[calc(100vh-68px)] w-full max-w-[1400px] flex-col items-center justify-center px-6 pb-20 pt-14 text-center sm:px-10">
        <p className="mb-3 text-[0.8rem] font-semibold uppercase tracking-[0.22em] text-[#7da2ff]">MarketLens Professional</p>
        <h1 className="max-w-[980px] text-balance font-['Space_Grotesk',sans-serif] text-[clamp(2.4rem,6.8vw,7rem)] leading-[0.98] font-bold tracking-[-0.02em] text-white">
          Look first / Then leap.
        </h1>
        <p className="mt-4 max-w-[760px] text-[clamp(1rem,1.7vw,2rem)] leading-[1.35] text-[#d6dff4]">
          The best trades require research, then commitment.
        </p>

        <div className="mt-9 flex flex-col items-center gap-3">
          <Link
            href="/overview"
            className="inline-flex h-[74px] items-center justify-center rounded-[20px] bg-white px-10 text-[2rem] font-semibold text-[#0d1420] shadow-[0_20px_50px_rgba(0,0,0,0.3)] transition hover:brightness-95"
          >
            Get started for free
          </Link>
          <span className="text-[1.55rem] text-[#dde6fb]">$0 forever, no credit card needed</span>
        </div>

        <div className="absolute bottom-8 right-8 hidden w-[360px] items-center justify-between rounded-full border border-white/20 bg-black/40 px-4 py-2 text-left backdrop-blur-sm lg:flex">
          <div>
            <div className="text-[1.25rem] font-semibold text-white">Scott "Kidd" Poteet</div>
            <div className="text-[1rem] text-[#c8d5f1]">Polaris Dawn astronaut</div>
          </div>
          <div className="inline-flex h-11 w-11 items-center justify-center rounded-full bg-white/15 text-sm">SK</div>
        </div>
      </div>
    </section>
  );
}
