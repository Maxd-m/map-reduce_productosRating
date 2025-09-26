package com.example;

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import com.example.App.AvgMapper;
import com.example.App.AvgReducer;

public class App {

    public static class AvgMapper 
        extends Mapper<Object, Text, Text, DoubleWritable> {
        
        private Text tienda = new Text();
        private DoubleWritable rating = new DoubleWritable();
        
        public void map(Object key, Text value, Context context) 
                throws IOException, InterruptedException {
            String[] fields = value.toString().split(",");
            if (fields.length >= 5) {
                tienda.set(fields[2].trim());
                try {
                    rating.set(Double.parseDouble(fields[4].trim()));
                    context.write(tienda, rating);
                } catch (NumberFormatException e) {
                    // Skip invalid salary entries
                }
            }
        }
    }

    public static class AvgReducer 
        extends Reducer<Text, DoubleWritable, Text, Text> {
        
        private Text result = new Text();
        
        public void reduce(Text key, Iterable<DoubleWritable> values, Context context) 
                throws IOException, InterruptedException {
            
            int tot_prod = 0;

            int high_rt_prod = 0;
            double perc_hrp = 0.0;

            double avg_rat = 0.0;
            // int count_avg=0;
            double sum_avg=0.0;

            for (DoubleWritable val : values) {
                double rating = val.get();
                if (rating>=4.5) {
                    high_rt_prod ++;
                }
                
                sum_avg=sum_avg+rating;
                tot_prod++;
            }
            
            if (tot_prod > 0) {
                perc_hrp = ((double) high_rt_prod / tot_prod) * 100;
                avg_rat = sum_avg/tot_prod;

                String resString = String.format(
                "Highly Rated Products: %d (%.1f%%) | Average Rating: %.2f | Total Products: %d",
                high_rt_prod, perc_hrp, avg_rat, tot_prod
                );

                result.set(resString);
                context.write(key, result);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, " ratings de productos");
        
        job.setJarByClass(App.class);
        job.setMapperClass(AvgMapper.class);
        job.setReducerClass(AvgReducer.class);
        
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(DoubleWritable.class);
        
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
