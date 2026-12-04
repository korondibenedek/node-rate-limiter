export function InputValidation(input: number){
    if(input< 0){
        throw new RangeError("Input should be a non-negative number");
    }

    if(Number.isNaN(input)){
        throw new RangeError("Input should be a number");
    }

    if(!Number.isFinite(input)){
        throw new RangeError("Input should be a Finite number");
    }
}