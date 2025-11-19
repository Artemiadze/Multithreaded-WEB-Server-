use std::{
    sync::{Arc, Mutex, mpsc},
    thread,
};

pub struct ThreadPool{
    workers: Vec<Worker>, // vector to hold worker threads
    sender: Option<mpsc::Sender<Job>>, 
}

impl ThreadPool{
    /// Create a new ThreadPool.
    ///
    /// The size is the number of threads in the pool.
    ///
    /// The `build` function return Err if the size is zero.
    ///
    /// The `execute` function send the job it wants to execute through the sender.
    pub fn build(size: usize) -> Result<ThreadPool, PoolCreationError> {
        if size == 0{
            return Err(PoolCreationError::ZeroSize);
        }

        let (sender, receiver) = mpsc::channel();

        // Arc allows multiple Worker instances to share a receiver
        // Mutex ensures that only one  gets a job from the receiver at a time.
        let receiver = Arc::new(Mutex::new(receiver));

        let mut workers = Vec::with_capacity(size);

        for id in 0..size {
            // create some threads and store them in the vector
            workers.push(Worker::new(id, Arc::clone(&receiver)));
        }

        Ok(ThreadPool { workers, sender: Some(sender) })
    }

    pub fn execute<F>(&self, f: F)
    where 
        F: FnOnce() + Send + 'static,
    {
        let job = Box::new(f);
        // send the job to the worker threads through the channel
        self.sender.as_ref().unwrap().send(job).unwrap();
    }
}

type Job = Box<dyn FnOnce() + Send + 'static>;

#[derive(Debug)]
pub enum PoolCreationError {
    ZeroSize,
}

struct Worker {
    id: usize,
    thread: thread::JoinHandle<()>,
}

impl Worker {
    fn new(id: usize, receiver: Arc<Mutex<mpsc::Receiver<Job>>>) -> Worker {
        // asking endlessy the receiving end of the channel for a job 
        // and running the job when it gets one
        let thread = thread::spawn(move || {
            loop {
                let message = receiver.lock().unwrap().recv();

                match message {
                    Ok(job) => {
                        println!("Worker {id} got a job; executing.");

                        job();
                    }
                    Err(_) => {
                        println!("Worker {id} disconnected; shutting down.");
                        break;
                    }
                }
            }
        });

        Worker {
            id,
            thread,
        }
    }
}

impl Drop for ThreadPool{
    fn drop(&mut self){
        drop(self.sender.take());

        // iteration elements for droping
        for worker in self.workers.drain(..) {
            println!("Shutting down worker {}", worker.id);

            worker.thread.join().unwrap();
        }
    }
}
