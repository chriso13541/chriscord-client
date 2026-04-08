mod app;
mod net;
mod storage;
mod types;

use app::App;

fn main() {
    // Build a multi-threaded Tokio runtime in a background thread.
    // eframe takes over the main thread (required by many windowing APIs),
    // so we can't use #[tokio::main] here.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("Failed to build Tokio runtime");

    let handle = rt.handle().clone();

    // Keep the runtime alive for the duration of the process.
    std::thread::spawn(move || {
        rt.block_on(std::future::pending::<()>());
    });

    let opts = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_title("Chriscord")
            .with_inner_size([900.0, 600.0])
            .with_min_inner_size([600.0, 400.0]),
        ..Default::default()
    };

    eframe::run_native(
        "Chriscord",
        opts,
        Box::new(move |cc| Box::new(App::new(cc, handle))),
    )
    .expect("Failed to start Chriscord");
}
